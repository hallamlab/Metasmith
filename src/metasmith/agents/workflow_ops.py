from __future__ import annotations

import json
import os
import re
import shutil
import tempfile
from pathlib import Path
from typing import Iterable

import yaml

from ..constants import AgentPaths, MODULE_PATH
from ..env import ContainerDef, Environment, Rootfs, Runtime
from ..logging import Log
from ..models.libraries import (
    DataInstanceLibrary, DataInstanceLibraryView, Gpus, LOCAL_LABEL, Resources,
    TransformInstanceLibrary, TransformInstanceLibraryView,
)
from ..models.remote import GlobusSource, Logistics, LogisticsResult, Source, SourceType
from ..models.solver import Dependency, Transform
from ..models.solver_backend import SEARCH_BUDGET
from ..models.workflow import WorkflowPlan, WorkflowTask
from ..models.workflow.nextflow_codegen import PULLS_FILE
from ..models.workflow.setup import SetupFootprint, setup_subplan
from ..coms.terminals import IDLE_TIMEOUT, PROBE_TIMEOUT
from .conda import (
    NO_RECIPE, _conda_frontend, _create_conda_envs, _find_recipes, _manifest_envs, _recipe_roots,
)
from .ceiling import ResourceCeilingError, check_launch
from .headroom import check_headroom, render_probe
from .images import _manifest_images, _pulls_to_run
from .portability import _check_env_portability, _read_env_manifest, _read_env_manifest_doc
from .shell import AgentShell
from .spec import CaseViews, plan_views
from .targets import ResourceOverrides, TargetBuilder, TargetSpec
from .agent_lock import exclusive
from .run_host import LAUNCH_CLEAR, LaunchClear, SlurmLaunchClear


def GetNxfConfigPresets(folder: Path = MODULE_PATH/"nextflow_config") -> dict[str, Path]:
    if not folder.exists(): raise FileNotFoundError(folder)
    presets: dict[str, Path] = {}
    for f in folder.iterdir():
        if f.is_dir(): continue
        if not f.name.endswith(".nf"): continue
        presets[f.stem] = f.absolute()
    return presets


# The first release whose ExecutionContext takes ExecWithEnv(env=, cmd=). An
# older engine stages and launches such a library cleanly, then raises a
# TypeError inside every task.
ONE_CALL_DISPATCH_SINCE = (0, 23, 0)
_ENGINE_VERSION = re.compile(r"\bmetasmith (\d+)\.(\d+)\.(\d+)\b")


class EngineMismatch(RuntimeError):
    pass


def _library_dispatch_floor(task) -> "tuple[int, int, int]|None":
    for step in task.plan.steps:
        scan = getattr(step.transform, "_env_scan", None)
        if scan is not None and scan.runs:
            return ONE_CALL_DISPATCH_SINCE
    return None


def _probe(sh_remote, cmd: str, what: str) -> list[str]:
    # A cold agent's first call can sit silent past the idle timeout while it
    # pulls or starts its image; a check that cannot read its answer is skipped.
    try:
        return sh_remote.Exec(
            cmd, history=True, quiet=True, idle_timeout=PROBE_TIMEOUT, what=what,
        ).out
    except TimeoutError as e:
        Log.Warn(f"{e}; staging continues without that check")
        return []


def _assert_engine_runs_library(sh_remote, task) -> None:
    floor = _library_dispatch_floor(task)
    if floor is None: return
    out = _probe(sh_remote, "./msm --version 2>&1", "reading the agent's engine version")
    found = [m for m in map(_ENGINE_VERSION.search, out) if m]
    if not found:
        Log.Warn(
            "could not read the agent's engine version, so the library's dispatch API "
            f"was not checked against it: {out[-5:]}"
        )
        return
    engine = tuple(int(x) for x in found[-1].groups())
    if engine >= floor: return
    need = ".".join(str(x) for x in floor)
    have = ".".join(str(x) for x in engine)
    raise EngineMismatch(
        f"the agent runs metasmith {have}, but this library launches its tools with "
        f"ExecWithEnv(env=, cmd=), which needs metasmith {need} or later; every task would "
        f"fail with a TypeError on the agent. Redeploy the agent with an image of {need} or "
        f"later, or stage the library release that matches {have}"
    )


def _missing_on_agent(sh_remote, paths: list[Path]) -> list[Path]:
    check = "\n".join(f'[ -e "{p}" ] || echo "MISSING::{p}"' for p in paths)
    return [Path(ln.split("MISSING::", 1)[1].strip())
            for ln in _probe(sh_remote, check, "checking the inputs on the agent host") if "MISSING::" in ln]


def _remote_stats(sh_remote, paths: list[Path]) -> dict[Path, str]:
    check = "\n".join(f'echo "STAT::{p}::$(stat -c "%s %Y" "{p}" 2>/dev/null || stat -f "%z %m" "{p}" 2>/dev/null)"' for p in paths)
    out: dict[Path, str] = {}
    for ln in _probe(sh_remote, check, "checking the copied inputs"):
        if ln.startswith("STAT::"):
            p, _, st = ln[len("STAT::"):].rpartition("::")
            out[Path(p)] = st.strip()
    return out


def _send_local_inputs(sh_remote, task, home: Source|None, inputs_root: Path) -> dict[Path, Path]:
    # Copies each absolute input the agent host lacks into `inputs_root`, mirroring
    # its local path, and returns original -> copy. `home` is None when the agent
    # cannot be copied to, which leaves a missing input an error.
    given = sorted({inst.ResolvePath() for inst in task.plan.given if inst.path.is_absolute()})
    missing = _missing_on_agent(sh_remote, given) if given else []
    if not missing: return {}
    copyable = [p for p in missing if home is not None and p.exists()]
    gone = [p for p in missing if p not in copyable]
    if gone:
        lines = "\n".join(f"  - {p}" for p in gone)
        if any(p.exists() for p in gone):
            todo = (
                "This agent's home cannot be copied to from here, so put each input on the "
                "agent host yourself and point its row at the path there."
            )
        else:
            todo = "They are not on this machine either, so there is nothing to copy. Point each row at a file that exists."
        raise FileNotFoundError(
            f"cannot stage workflow [{task._key}]: {len(gone)} input(s) do not exist on "
            f"the agent host:\n{lines}\n{todo}"
        )
    relocated = {p: inputs_root/p.relative_to("/") for p in copyable}
    Log.Info(f"copying [{len(relocated)}] input(s) to the agent at [{inputs_root}]")
    mover = Logistics()
    for p, q in relocated.items():
        mover.QueueTransfer(src=Source(address=str(p), type=SourceType.DIRECT), dest=home.ReplacePathWith(q))
    try:
        res = mover.ExecuteTransfers(label="inputs", resolve_symlinks=True)
    except Exception as e:
        res = LogisticsResult(completed=[], errors=[f"{type(e).__name__}: {e}"])
    done = {d.address for _, d in res.completed}
    stats = _remote_stats(sh_remote, [q for p, q in relocated.items() if p.is_file()])
    failed = []
    for p, q in relocated.items():
        if home.ReplacePathWith(q).address not in done:
            failed.append(p)
        elif p.is_file() and stats.get(q) != f"{p.stat().st_size} {int(p.stat().st_mtime)}":
            failed.append(p)
    if failed:
        lines = "\n".join(f"  - {p} -> {relocated[p]}" for p in failed)
        errors = "\n".join(res.errors[-10:])
        raise RuntimeError(
            f"cannot stage workflow [{task._key}]: copying {len(failed)} input(s) to the agent "
            f"failed, or the copy differs from the file here:\n{lines}\n"
            f"Check the agent host has space and the path is writable, delete any copy listed "
            f"above, and stage again." + (f"\n{errors}" if errors else "")
        )
    return relocated


# Keys the engine itself reads from a run's params, beside those the preset and
# the plan's transforms read.
ENGINE_PARAM_KEYS = frozenset({
    "executor", "localExecutor", "process", "slurmAccount", "slurmGpuAccount", "hostName", "workspace",
    "home", "output", "testSpread", "bootstrap_def", "gpus", "rootfs",
})
_PRESET_PARAM = re.compile(r"\bparams\.([A-Za-z_][A-Za-z0-9_]*)")


def _plan_param_keys(task) -> "list[str]|None":
    keys: set[str] = set()
    for step in task.plan.steps:
        scan = getattr(step.transform, "_env_scan", None)
        if scan is None or scan.param_keys_dynamic:
            return None
        keys |= scan.param_keys
    return sorted(keys)


def _unread_params(given: dict, plan_keys: list[str], preset_text: str) -> list[str]:
    known = set(ENGINE_PARAM_KEYS) | set(plan_keys) | set(_PRESET_PARAM.findall(preset_text))
    # A driver spells a nested key with underscores, and the engine nests it again.
    prefixes = {x[:-1] for x in known if x.endswith("*")}
    def _read(k: str) -> bool:
        if any(k.startswith(p) for p in prefixes): return True
        return k in known or any(k.startswith(f"{x}_") or x.startswith(f"{k}_") for x in known)
    return sorted(str(k) for k in given if not _read(str(k)))


def _warn_unread_params(sh_remote, workspace: Path, given: dict, preset_text: str) -> None:
    import json as _json
    res = sh_remote.Exec(
        f"cat {workspace/AgentPaths.INTERNALS/AgentPaths.PARAM_KEYS_FILE} 2>/dev/null",
        history=True, quiet=True,
        idle_timeout=PROBE_TIMEOUT, what="reading the params the plan reads",
    )
    try:
        plan_keys = _json.loads("\n".join(res.out) or "null")
    except ValueError:
        return
    if not isinstance(plan_keys, list): return
    for k in _unread_params(given, plan_keys, preset_text):
        Log.Warn(
            f"run param [{k}] is read by no transform in this plan, by the preset or by the "
            f"engine, so it changes nothing; check its spelling"
        )


def _read_step_resources(sh_remote, workspace: Path) -> str:
    # The per-step requests a stage wrote. A workspace staged before this file
    # existed simply has nothing to check, which is not an error.
    try:
        res = sh_remote.Exec(
            f"cat {workspace/AgentPaths.NXF_RES} 2>/dev/null",
            history=True, quiet=True,
            idle_timeout=PROBE_TIMEOUT, what="reading the step resources",
        )
        return "\n".join(res.out)
    except Exception as e:
        Log.Warn(f"could not read [{AgentPaths.NXF_RES}]: {e}")
        return ""


def _render_resource_overrides(resource_overrides) -> str:
    if resource_overrides is None: return ""
    TAB="\t"
    lines = [
        "",
        "process {"
    ]
    for tr, res in resource_overrides.items():
        if tr=="all" or tr=="*":
            key = f".*"
        elif isinstance(tr, int):
            p = tr
            key = f"p{p:02}__.*"
        elif isinstance(tr, str):
            key = f".*__{tr}"
        else:
            key = f".*__{tr.name}"

        if isinstance(res, Resources):
            lines += [
                TAB+f"withName: '{key}' "+"{",
            ]+[TAB+TAB+x for x in res.AsNextflowFormat(is_config=True)]+[
                TAB+"}",
            ]
        else:
            raise TypeError(f"resouce specification in unexpected format: [{type(res)}]")
    lines += [
        "}",
        "",
    ]
    return "\n".join(lines)


def _render_executor_config(executor: dict|None) -> list[str]:
    # Sizing the executor through `params` does not work, and fails silently.
    #
    # The presets declare `executor { cpus = params.executor.cpus; ... }`, and
    # that block is evaluated while the config is being parsed -- at which point
    # `params` holds only what the config's own `params { }` block declared. The
    # `-params-file` merge lands afterwards, so the executor keeps the preset's
    # defaults while `params.executor` reads correctly at runtime and every
    # caller believes it was heard. An 8 GB local executor then refuses at
    # submit every step asking for more, `errorStrategy = ignore` swallows the
    # refusal, and the run reports completed having produced nothing.
    #
    # Appending a literal block to the same config file is what actually binds:
    # within one file the later assignment wins, which is the same mechanism
    # `resource_overrides` already relies on.
    if not isinstance(executor, dict) or not executor: return []
    TAB = "\t"
    lines = ["", "executor {"]
    for key, value in executor.items():
        if value is None: continue
        rendered = value if isinstance(value, (int, float)) else f"'{value}'"
        lines.append(f"{TAB}{key} = {rendered}")
    lines += ["}", ""]
    return lines


def SplitParamKeys(d: dict) -> dict:
    parsed = {}
    for k, v in d.items():
        k = str(k)
        if isinstance(v, dict):
            v = SplitParamKeys(v)
        stacks = [x for x in k.split("_") if x != ""] if "_" in k else [k]
        if len(stacks)>1:
            _d_curr = parsed
            for _k in stacks[:-1]:
                _nxt = _d_curr.get(_k)
                if not isinstance(_nxt, dict): _nxt = {}
                _d_curr[_k] = _nxt
                _d_curr = _nxt
            _d_curr[stacks[-1]] = v
        else:
            parsed[stacks[0]] = v
    return parsed


# The shipped preset's default, and the example the GUI and CLI show.
SLURM_ACCOUNT_PLACEHOLDERS = {"", "<slurm_account>", "st-you-1"}


def SlurmAccountProblem(config_text: str, params: dict) -> str|None:
    if "slurmAccount" not in config_text: return None
    process = params.get("process")
    cluster_options = process.get("clusterOptions") if isinstance(process, dict) else None
    if cluster_options:
        m = re.search(r"--account[= ](\S*)", str(cluster_options))
        if m and m.group(1).strip("'\"") in SLURM_ACCOUNT_PLACEHOLDERS:
            return f"process.clusterOptions charges the placeholder account [{m.group(1)}]"
        return None
    account = params.get("slurmAccount")
    if account is None:
        found = re.findall(r"""^\s*(?:params\.)?slurmAccount\s*=\s*['"]([^'"]*)['"]""", config_text, re.M)
        account = found[-1] if found else ""
    if str(account).strip() in SLURM_ACCOUNT_PLACEHOLDERS:
        return (
            f"slurmAccount is [{account}]; set the param slurmAccount to the Slurm account"
            f" to charge, on the agent's default params or on this run"
        )
    return None

def GpuListProblem(config_text: str, params: dict, steps: dict) -> str|None:
    if "slurmAccount" not in config_text: return None
    needy = sorted(
        f"{v.get('transform')} (step {v.get('step')})"
        for v in steps.values() if v.get("gpus") == Gpus.REQUIRED.value
    )
    if not needy: return None
    if params.get("gpus"): return None
    if re.search(r"^\s*(?:params\.)?gpus\s*=", config_text, re.M): return None
    return (
        f"{len(needy)} step(s) need a GPU and the preset lists none: {', '.join(needy)}."
        f" Give the agent a gpus param, a JSON list of this site's cards, or fill the preset's params.gpus block"
    )


# nproc, then MemTotal, then the tightest memory.max on this shell's cgroup path. A login
# node's user slice caps memory well below what `free` reports (16 GiB per user on fir).
HOST_SIZE_PROBE = (
    "nproc; free -b | awk '/^Mem:/{print $2}'; "
    "d=/sys/fs/cgroup$(awk -F: '$1==\"0\"{print $3}' /proc/self/cgroup 2>/dev/null); m=max; "
    "while [ -n \"$d\" ] && [ \"$d\" != /sys/fs/cgroup ] && [ \"$d\" != / ]; do "
    "v=$(cat \"$d/memory.max\" 2>/dev/null); "
    "case \"$v\" in ''|max) ;; *) if [ \"$m\" = max ] || [ \"$v\" -lt \"$m\" ]; then m=$v; fi ;; esac; "
    "d=$(dirname \"$d\"); done; echo $m"
)
HOST_MEMORY_SHARE = 0.85
# A login node is shared, so local steps under a scheduler preset get at most this many cpus
# unless the run's params.localExecutor.cpus says otherwise.
SCHEDULER_LOCAL_CPUS = 8


def ParseHostSize(lines: list[str]) -> "tuple[int, int] | None":
    lines = [x.strip() for x in lines if x.strip()]
    if len(lines) < 2: return None
    try:
        cpus, mem = int(lines[0]), int(lines[1])
    except ValueError:
        return None
    if len(lines) > 2 and lines[2].isdigit():
        mem = min(mem, int(lines[2]))
    return cpus, mem


def _slurm_memory_gb(spec: str) -> "float | None":
    m = re.fullmatch(r"\s*([\d.]+)\s*([KMGT]?)B?\s*", spec.upper())
    if m is None: return None
    scale = {"K": 1/1024**2, "M": 1/1024, "": 1/1024, "G": 1, "T": 1024}[m.group(2)]
    return float(m.group(1))*scale


def _render_local_executor(
    local_params: dict|None, host: "tuple[int, int] | None", driver_job: "tuple[int, float] | None",
) -> list[str]:
    # Under a scheduler preset the flat `executor.cpus`/`executor.memory` bound only the local
    # executor, which runs the `local` steps on the driver's host. The preset's own
    # `params.localExecutor` reads are fixed before the params file merges, so the size is
    # appended here, from the host the driver will run on.
    local_params = local_params if isinstance(local_params, dict) else {}
    if driver_job is not None:
        cpus, gb = driver_job[0], driver_job[1]*HOST_MEMORY_SHARE
    elif host is not None:
        cpus = min(max(1, host[0]-1), SCHEDULER_LOCAL_CPUS)
        gb = host[1]/(1024**3)*HOST_MEMORY_SHARE
    else:
        cpus, gb = None, None
    if local_params.get("cpus") is not None: cpus = int(local_params["cpus"])
    memory = local_params.get("memory")
    if memory is None and gb is not None: memory = f"{max(1, int(gb))} GB"
    if cpus is None and memory is None: return []
    body = "; ".join(x for x in [
        None if cpus is None else f"cpus = {cpus}",
        None if memory is None else f"memory = '{memory}'",
    ] if x)
    return ["", f"executor {{ {body} }}", ""]


def _render_process_literals(process_params: dict|None) -> list[str]:
    # `array` sizes the job arrays when the process is compiled, so it cannot be a closure
    # reading params at task time the way every other preset key is.
    if not isinstance(process_params, dict) or process_params.get("array") is None: return []
    return ["", f"process {{ array = {int(process_params['array'])} }}", ""]


def _refuse_if_live(sh, workspace: Path, doing: str):
    # Identical workflows share a task key and so a workspace: a second one must
    # not write its params, config or plan over a live run's.
    res = sh.Exec(
        LaunchClear(workspace), history=True, quiet=True,
        idle_timeout=PROBE_TIMEOUT, what="checking for a live run",
    )
    if LAUNCH_CLEAR not in res.out:
        raise RuntimeError(f"refusing to {doing}: " + "\n".join(res.err or res.out))


class _WorkflowOps:
    def GenerateWorkflow(
        self,
        samples: Iterable[DataInstanceLibraryView|DataInstanceLibrary],
        resources: Iterable[DataInstanceLibraryView|DataInstanceLibrary],
        transforms: list[TransformInstanceLibrary|TransformInstanceLibraryView],
        targets: TargetBuilder | list[str],
        max_iter: int=SEARCH_BUDGET, max_refine: int|None=None, seed: int=42,
    ):
        return plan_views(
            [CaseViews("case", list(samples), [], targets)],
            resources=resources, transforms=transforms,
            max_iter=max_iter, max_refine=max_refine, seed=seed,
        )

    def _get_mock_container(self, task: WorkflowTask, relocated: dict[Path, Path]|None=None):
        binds = task.GetOutsideInputFolders(Path(str(self.real_path or self.home.GetPath())), relocated)
        mock = Environment(
            image=self.container,
            runtime=self.runtime,
            native=self.native,
            container=ContainerDef(binds=[
                (p, p)
                for p in binds
            ]),
        )
        return mock

    @exclusive("staging a workflow")
    def StageWorkflow(
        self, task: WorkflowTask, on_exist: str = "update",
        verify_external_paths: bool=False, idle_timeout: float|None = IDLE_TIMEOUT,
        rootfs: Rootfs|str|None = None, prune_libraries: bool = True,
    ):
        task.RefuseIfDeferred()
        rootfs = Rootfs.Parse(rootfs) if rootfs is not None else None
        VALID_ON_EXIST = {"skip", "error", "clear", "update", "update_workflow", "update_data"}
        assert on_exist in VALID_ON_EXIST, f"on_exist option [{on_exist}] is not one of {VALID_ON_EXIST}"
        Log.Info(f"staging workflow [{task.GetKey()}]")
        agent_shell = AgentShell(self)
        task_stage_partial = False
        with agent_shell as sh_remote:
            remote_path = AgentPaths.to_task(task._key, root=self.home.GetPath())
            remote_work_path = remote_path.parent.parent
            FLAG = "task already staged"
            res = sh_remote.Exec(
                f'[ -e {remote_work_path} ] && echo "{FLAG}"', history=True, quiet=True,
                idle_timeout=PROBE_TIMEOUT, what="checking whether the task is already staged",
            )
            if FLAG in res.out:
                _refuse_if_live(sh_remote, remote_work_path, f"stage [{task._key}]")
                _msg = f"task already staged at [{remote_work_path}]"
                if on_exist not in {"error"}:
                    Log.Warn(_msg)
                match on_exist:
                    case "error":
                        raise FileExistsError(_msg)
                    case "skip":
                        return
                    case "clear":
                        Log.Warn(f"clearing previously staged task")
                        _to_delete_src = remote_work_path
                        _to_delete = _to_delete_src.with_suffix(".to_delete")
                        sh_remote.Exec(
                            f"mv {_to_delete_src} {_to_delete} && rm -rf {_to_delete}",
                            idle_timeout=idle_timeout, what="clearing the previously staged task",
                        )
                    case "update":
                        Log.Warn(f"updating previously staged task")
                    case "update_data":
                        Log.Warn(f"resending data for previously staged task")
                        task_stage_partial = "data_only"
                    case "update_workflow":
                        Log.Warn(f"recompiling workflow for previously staged task")
                        task_stage_partial = "transforms_only"

            _assert_engine_runs_library(sh_remote, task)
            relocated = _send_local_inputs(
                sh_remote, task,
                home=self.home if self._is_ssh() else None,
                inputs_root=Path(str(self.real_path or self.home.GetPath()))/AgentPaths.INPUTS,
            )
            Log.Info(f"sending context for workflow [{task._key}]")
            task.SaveAs(
                self.home.ReplacePathWith(remote_path),
                partial=task_stage_partial, prune=prune_libraries,
            )
            sh_remote.Exec(
                f"cat > {remote_path/WorkflowTask.RELOCATED_FILE} <<'MSM_RELOCATED'\n"
                f"{yaml.dump({str(p): str(q) for p, q in relocated.items()})}MSM_RELOCATED",
                history=True, quiet=True,
                idle_timeout=PROBE_TIMEOUT, what="recording the copied inputs",
            )
            Log.Info(f"staging")
            mock = self._get_mock_container(task, relocated)
            if len(mock.container.binds) > 0:
                Log.Info(f"external binds {[str(src) for src, _dst in mock.container.binds]}")
            binds = mock.MakeBindsParam()
            _rootfs_arg = f" rootfs={rootfs.value}" if rootfs is not None else ""
            sres = sh_remote.Exec(f"""\
                export BINDS="{binds}"
                ./msm api stage_workflow -a task_key={task._key} verify={verify_external_paths} host=$(hostname){_rootfs_arg}
            """, timeout=None, history=True, idle_timeout=idle_timeout, what="compiling the workflow on the agent")
            if sres.exit_code not in (0, None):
                tail = "\n".join((sres.err or sres.out)[-40:])
                raise RuntimeError(
                    f"staging [{task._key}] failed on the agent (exit {sres.exit_code}):\n{tail}"
                )
            import json as _json
            keys_file = remote_work_path / AgentPaths.INTERNALS / AgentPaths.PARAM_KEYS_FILE
            sh_remote.Exec(
                f"cat > {keys_file} <<'MSM_PARAM_KEYS'\n{_json.dumps(_plan_param_keys(task))}\nMSM_PARAM_KEYS",
                history=True, quiet=True,
                idle_timeout=PROBE_TIMEOUT, what="recording the params the plan reads",
            )
            launcher_path = remote_work_path / AgentPaths.LAUNCHER_FILE
            res = sh_remote.Exec(
                f'[ -e {launcher_path} ] && echo "launcher-staged"', history=True, quiet=True,
                idle_timeout=PROBE_TIMEOUT, what="checking the compiled launcher",
            )
            assert "launcher-staged" in res.out, f"stage_workflow returned but launcher missing at [{launcher_path}]"

    def GetNxfConfigPresets(self, folder: Path = MODULE_PATH/"nextflow_config"):
        return GetNxfConfigPresets(folder)

    def _assert_staged(self, shell, task_key: str) -> Path:
        workspace = AgentPaths.to_task(task_key, root=self.home.GetPath()).parent.parent
        FLAG = "workspace exists"
        res = shell.Exec(
            f"[ -e {workspace} ] && echo '{FLAG}'", history=True, quiet=True,
            idle_timeout=PROBE_TIMEOUT, what="checking the staged workspace",
        )
        assert FLAG in res.out, f"task not staged, expected [{workspace}] to exist"
        return workspace

    @exclusive("setting up environments")
    def SetupEnvironment(
        self, task: WorkflowTask|str, force: bool=False, library: Path|str|None=None,
    ) -> dict:
        # Build the tool conda envs a staged task names, on a mamba or native agent.
        # A container agent's images are pulled by the setup run's first steps.
        task_key = task.GetKey() if isinstance(task, WorkflowTask) else task
        if self._pulls_images():
            raise ValueError(
                f"a [{self.runtime.name}] agent's tool images are pulled by the setup run,"
                f" so there are no environments to build outside it"
            )

        with AgentShell(self) as sh_remote:
            workspace = self._assert_staged(sh_remote, task_key)
            doc = _read_env_manifest_doc(sh_remote, workspace)
            envs, no_conda, unknown = _manifest_envs(doc)
            if unknown:
                Log.Warn(
                    f"could not tell which environments [{len(unknown)}] step(s) need"
                    f" (re-stage to record them): {', '.join(unknown)}"
                )
            frontend = _conda_frontend(sh_remote)
            report = []
            if frontend is None:
                Log.Warn(
                    f"neither mamba nor conda is on this agent's PATH, so [{len(envs)}]"
                    f" tool environment(s) cannot be created here"
                )
            else:
                recipes = _find_recipes(envs, _recipe_roots(library))
                report = _create_conda_envs(
                    sh_remote, recipes, frontend, self.home.GetPath(), force=force,
                )
        return {
            "task_key": task_key,
            "runtime": "native" if self.native else self.runtime.name,
            "mode": "conda",
            "frontend": frontend,
            "needed": envs,
            "envs": report,
            "created": sum(1 for r in report if r["ok"] and not r["skipped"]),
            "already_present": sum(1 for r in report if r["skipped"]),
            "no_recipe": [r["env"] for r in report if r["reason"] == NO_RECIPE],
            "no_conda": no_conda,
            "unknown": unknown,
        }

    def _resolve_params(self, params: dict|Path|str|None):
        if not self.default_params: return params
        if isinstance(params, (Path, str)):
            Log.Warn(
                f"params given as a file [{params}], so this agent's "
                f"{len(self.default_params)} default param(s) are not applied"
            )
            return params
        return dict(self.default_params) | dict(params or {})

    @exclusive("setting up a workflow")
    def SetupWorkflow(
        self, task: WorkflowTask, config_file: Path|None=None, params: dict|Path|str|None=None,
        is_local_preset: bool|None=None, force: bool=False, library: Path|str|None=None,
    ) -> dict:
        # A run of the full plan's sample-free steps. Their products land in this
        # agent's cache under the keys the full run will ask for, so the real run
        # serves them as hits. A container agent's run pulls every tool image of the
        # full plan first, as steps of its own; a conda agent builds its envs here.
        Log.Info(SetupFootprint.Of(task).line)
        pulls = self._pulls_images()
        sub = setup_subplan(task, pull_images=pulls)
        environment = None
        if not pulls:
            self.StageWorkflow(task, "update")
            environment = self.SetupEnvironment(task.GetKey(), force=force, library=library)
        self.StageWorkflow(sub, "update")
        self.RunWorkflow(sub.GetKey(), config_file=config_file, params=params, is_local_preset=is_local_preset)
        return {
            "task_key": task.GetKey(),
            "setup_task_key": sub.GetKey(),
            "steps": [step.transform.name for step in sub.plan.steps],
            "environment": environment,
        }

    def _pulls_images(self) -> bool:
        return not (self.native or self.runtime == Runtime.MAMBA)

    @exclusive("launching a run")
    def RunWorkflow(
            self,
            task: WorkflowTask|str,
            config_file: Path|None=None,
            params: dict|Path|str|None=None,
            resource_overrides: ResourceOverrides|None=None,
            stub_delay: float=0,
            is_local_preset: bool|None=None,
        ) -> None:
        is_dry_run = stub_delay>0
        if is_dry_run:
            Log.Info(f"starting dry run")
        if config_file is None:
            presets = self.GetNxfConfigPresets()
            wanted = self.default_preset or "local"
            assert wanted in presets, (
                f"this agent's default nextflow preset [{wanted}] is not one of "
                f"{sorted(presets)}"
            )
            config_file = presets[wanted]
        params = self._resolve_params(params)
        _given = yaml.safe_load(Path(params).read_text()) if isinstance(params, (Path, str)) else params
        _account_problem = SlurmAccountProblem(Path(config_file).read_text(), SplitParamKeys(_given or {}))
        if _account_problem:
            raise ValueError(f"refusing to launch: {_account_problem}")
        task_key = task.GetKey() if isinstance(task, WorkflowTask) else task
        agent_shell = AgentShell(self)
        with agent_shell as sh_remote:
            task_path = AgentPaths.to_task(task_key, root=self.home.GetPath())
            workspace = task_path.parent.parent
            FLAG = "workspace exists"
            res = sh_remote.Exec(
                f"[ -e {workspace} ] && echo '{FLAG}'", history=True, quiet=True,
                idle_timeout=PROBE_TIMEOUT, what="checking the staged workspace",
            )
            assert FLAG in res.out, f"task not staged, expected [{workspace}] to exist"
            _refuse_if_live(sh_remote, workspace, f"launch [{task_key}]")
            env_doc = _read_env_manifest_doc(sh_remote, workspace)
            check_headroom(
                sh_remote.Exec(
                    render_probe(workspace), history=True, quiet=True,
                    idle_timeout=PROBE_TIMEOUT, what="checking the agent home can create files",
                ).out,
                len(env_doc.get("steps", {})), task_key,
            )
            _gpu_problem = GpuListProblem(
                Path(config_file).read_text(), SplitParamKeys(_given or {}), env_doc.get("steps", {}),
            )
            if _gpu_problem:
                raise ValueError(f"refusing to launch: {_gpu_problem}")
            if _given:
                _warn_unread_params(sh_remote, workspace, _given, Path(config_file).read_text())

            agent_env = Environment(
                image=self.container, runtime=self.runtime, native=self.native,
                rootfs=self.rootfs,
            )
            _check_env_portability(env_doc.get("steps", {}), agent_env)

            _, _unknown = _manifest_images(env_doc)
            _pull_orders, _pulling, _unpulled = _pulls_to_run(
                sh_remote, env_doc, agent_env, self.home.GetPath(), self._pulls_images(),
            )
            sh_remote.Exec(
                f"cat > {workspace/PULLS_FILE} <<'MSM_PULLS'\n{json.dumps(_pull_orders)}\nMSM_PULLS",
                history=True, quiet=True,
                idle_timeout=PROBE_TIMEOUT, what="recording which images to pull",
            )
            if _pulling:
                Log.Info(
                    f"pulling [{len(_pulling)}] tool image(s) on this host before the steps"
                    f" that need them:\n  " + "\n  ".join(_pulling)
                )
            if _unpulled:
                Log.Warn(
                    f"[{len(_unpulled)}] tool image(s) are not in this agent's store and have"
                    f" no pull step, so the first task that needs each fetches it -- which"
                    f" fails on a compute node with no route to a registry. Stage the workflow"
                    f" again to give them pull steps:\n  " + "\n  ".join(_unpulled)
                )
            if _unknown:
                Log.Warn(
                    f"could not tell which images [{len(_unknown)}] step(s) need"
                    f" (re-stage to record them): {', '.join(_unknown)}"
                )

            Log.Info(f"sending config and params")
            mover = Logistics()
            rel_ws = workspace.relative_to(self.home.GetPath())
            ws_dest = self.home/rel_ws
            with tempfile.TemporaryDirectory() as temp_dir:
                temp_dir = Path(temp_dir)
                if params is None:
                    params = dict(nothing=None)
                parsed_params: dict = {}
                if isinstance(params, dict):
                    params_local = temp_dir/AgentPaths.NXF_PARAMS
                    parsed_params = SplitParamKeys(params)
                    with open(params_local, "w") as f:
                        yaml.safe_dump(parsed_params, f)
                    params_source = Source.FromLocal(params_local)
                elif isinstance(params, Path):
                    params_source = Source.FromLocal(params)
                mover.QueueTransfer(src=params_source, dest=ws_dest/AgentPaths.NXF_PARAMS)
                local_config = temp_dir/config_file.name
                shutil.copy(config_file, local_config)
                mover.QueueTransfer(src=Source.FromLocal(local_config), dest=ws_dest/AgentPaths.NXF_CONFIG)
                # Whether this run's config descends from the local preset --
                # the caller's word on that (`is_local_preset`) wins when given,
                # since the GUI always stages preset content under a fixed
                # `preset.nf` name and the stem can no longer say so. Absent
                # that, fall back to the stem for callers that pass
                # nextflow_config/local.nf directly.
                _is_local = is_local_preset if is_local_preset is not None else config_file.stem == "local"
                _host = ParseHostSize(sh_remote.Exec(
                    HOST_SIZE_PROBE, history=True, quiet=True,
                    idle_timeout=PROBE_TIMEOUT, what="sizing the host",
                ).out)
                if _is_local:
                    # The local preset's `executor` block is a static guess (see
                    # nextflow_config/local.nf) -- it has no way to know what the
                    # box actually has. The executing host's own size, appended
                    # here, overrides that guess with the real number every run.
                    if _host:
                        host_cpus, host_mem_bytes = _host
                        # headroom so nextflow's own pool doesn't compete with
                        # the OS and whatever else is running on the box for the
                        # last core or last slice of memory
                        cpus = max(1, host_cpus - 1)
                        mem_gb = max(1, int(host_mem_bytes / (1024**3) * HOST_MEMORY_SHARE))
                        with open(local_config, "a") as f:
                            f.write(f"\nexecutor {{ cpus = {cpus}; memory = '{mem_gb} GB' }}\n")
                    else:
                        Log.Warn("could not detect the local host's real cpus/memory; keeping the preset's static guess")
                else:
                    _driver_job = None
                    if os.environ.get("METASMITH_DRIVER_SLURM"):
                        _gb = _slurm_memory_gb(os.environ.get("METASMITH_DRIVER_SLURM_MEM", "8G"))
                        _driver_job = (int(os.environ.get("METASMITH_DRIVER_SLURM_CPUS", "2")), _gb or 8.0)
                    local_lines = _render_local_executor(parsed_params.get("localExecutor"), _host, _driver_job)
                    if local_lines:
                        with open(local_config, "a") as f:
                            f.write("\n".join(local_lines))
                # An explicit `params.executor` (e.g. a GUI-set override) is meant to
                # win over both the preset's static guess and the detected size
                # above -- append it last so its later assignment binds,
                # rather than relying on `params.executor.cpus` inside the preset's
                # own `executor {}` block, which reads correctly at runtime but is
                # evaluated too early (before -params-file is merged) to ever apply.
                executor_lines = _render_executor_config(parsed_params.get("executor"))
                if executor_lines:
                    with open(local_config, "a") as f:
                        f.write("\n".join(executor_lines))
                process_lines = _render_process_literals(parsed_params.get("process"))
                if process_lines:
                    with open(local_config, "a") as f:
                        f.write("\n".join(process_lines))
                # After every block that can move the ceiling -- the preset's
                # guess, the detected host, an explicit params.executor -- and
                # before the launcher is triggered, so a plan that cannot be
                # scheduled here says so instead of being discovered an hour in.
                _resources = _read_step_resources(sh_remote, workspace)
                if _is_local:
                    _on_this_host, _knob = None, "executor"
                else:
                    _on_this_host = {
                        proc for proc, step in env_doc.get("steps", {}).items()
                        if LOCAL_LABEL in (step.get("labels") or [])
                    }
                    _knob = "localExecutor"
                overrides_text = _render_resource_overrides(resource_overrides)
                if overrides_text:
                    with open(local_config, "a") as f:
                        f.write(overrides_text)
                _caps = check_launch(
                    local_config.read_text(), _resources, _on_this_host, _knob, overrides_text,
                )
                if _caps:
                    with open(local_config, "a") as f:
                        f.write("\n".join(_caps))
                mover.ExecuteTransfers(wait_for_complete=True)

            if is_dry_run:
                m = "dry run"
            else:
                m = "execution"
            Log.Info(f"triggering {m} of [{task_key}]")
            launcher = workspace / AgentPaths.LAUNCHER_FILE
            res = sh_remote.Exec(
                f"[ -e {launcher} ] && echo 'launcher-present'", history=True, quiet=True,
                idle_timeout=PROBE_TIMEOUT, what="checking the launcher",
            )
            assert "launcher-present" in res.out, f"launcher missing at [{launcher}]; re-stage the task"

            # Opt-in: a run whose driver must outlive a login-node session.
            #
            # A ten-sample run's driver vanished after 29 hours on a fir login
            # node while polling normally, orphaning its Slurm jobs and leaving
            # ready steps undispatched with no failure row anywhere. WHY is not
            # known. It was not the cgroup: `oom_kill` and `oom` are both 0 on
            # that user slice, and the 99% `memory.current` it sat at is 14.6
            # GiB of reclaimable page cache against 27 MB of anon, with
            # `max` counting reclaim events rather than kills.
            #
            # The argument for this branch does not depend on knowing. A driver
            # on a login node has no supervision, no wall, and no record, so
            # when it dies nobody can reconstruct what happened. In a Slurm job
            # it has all three, and `RUN.slurmjob` gives a watchdog something
            # to ask about. Resist the temptation to name a mechanism here: a
            # specific cause invites someone to address that cause and consider
            # the class handled.
            #
            # Off by default; every other caller is unaffected.
            slurm_wrap = os.environ.get("METASMITH_DRIVER_SLURM")
            if slurm_wrap:
                from .runner import RenderLauncher
                gres = sh_remote.Exec(
                    SlurmLaunchClear(workspace),
                    history=True, quiet=True,
                    idle_timeout=PROBE_TIMEOUT, what="checking for a live run",
                )
                assert LAUNCH_CLEAR in gres.out, "\n".join(gres.out + gres.err)
                bres = sh_remote.Exec(
                    f"grep '^export BINDS=' {launcher} | head -1", history=True, quiet=True,
                    idle_timeout=PROBE_TIMEOUT, what="reading the launcher's bind spec",
                )
                bind_line = next((ln for ln in bres.out if ln.strip()), 'export BINDS=""')
                binds = bind_line.split("=", 1)[1].strip().strip('"')
                fg_script = RenderLauncher(
                    task_key, self.setup_commands, binds, background=False,
                    workdir=str(workspace), start_relay=self._environment().needs_relay,
                )
                slurm_launcher = workspace / "start.slurm.sh"
                tag = "MSM_SLURM_LAUNCHER"
                wres = sh_remote.Exec(
                    f"cat > {slurm_launcher} <<'{tag}'\n{fg_script}\n{tag}\n"
                    f"chmod +x {slurm_launcher}",
                    history=True, quiet=True,
                    idle_timeout=PROBE_TIMEOUT, what="writing the Slurm driver launcher",
                )
                if wres.exit_code not in (0, None):
                    raise RuntimeError(
                        f"launch of [{task_key}] failed: cannot write [{slurm_launcher}]:\n"
                        + "\n".join(wres.out[-5:] + wres.err[-5:])
                    )
                mem = os.environ.get("METASMITH_DRIVER_SLURM_MEM", "8G")
                cpus = os.environ.get("METASMITH_DRIVER_SLURM_CPUS", "2")
                wall = os.environ.get("METASMITH_DRIVER_SLURM_TIME", "7-00:00:00")
                account = os.environ.get("METASMITH_DRIVER_SLURM_ACCOUNT", "")
                acct_flag = f"--account={account} " if account else ""
                sbatch_cmd = (
                    f"sbatch --parsable -J msm-driver-{task_key} --chdir={workspace} "
                    f"--time={wall} --mem={mem} --cpus-per-task={cpus} {acct_flag}"
                    f"--output={workspace}/{AgentPaths.INTERNALS}/driver_slurm.%j.out "
                    f"{slurm_launcher} {stub_delay:0.3f}"
                )
                sres = sh_remote.Exec(
                    sbatch_cmd, history=True, quiet=True,
                    idle_timeout=PROBE_TIMEOUT, what="submitting the driver as a Slurm job",
                )
                job_id = next((ln.strip() for ln in sres.out if ln.strip().isdigit()), None)
                assert job_id, f"sbatch did not return a job id; output was {sres.out!r}"
                rres = sh_remote.Exec(
                    f"echo {job_id} > {workspace}/{AgentPaths.RUN_SLURM_JOB_FILE}", history=True, quiet=True,
                    idle_timeout=PROBE_TIMEOUT, what="recording the driver's Slurm job id",
                )
                if rres.exit_code not in (0, None):
                    Log.Warn(
                        f"driver job [{job_id}] is queued, but its id could not be recorded in"
                        f" [{workspace}/{AgentPaths.RUN_SLURM_JOB_FILE}]; cancel it with"
                        f" `scancel {job_id}` if the run must stop:\n"
                        + "\n".join(rres.out[-5:] + rres.err[-5:])
                    )
                Log.Info(
                    f"driver for [{task_key}] submitted as Slurm job [{job_id}]; it runs on"
                    f" an allocated compute node rather than this login-node session -- use"
                    f" squeue/sacct on job [{job_id}], not this agent's PID-based tools, to"
                    f" check on it"
                )
            else:
                lres = sh_remote.Exec(
                    f"{launcher} {stub_delay:0.3f}", history=True,
                    idle_timeout=IDLE_TIMEOUT, what="launching the run",
                )
                if lres.exit_code not in (0, None):
                    raise RuntimeError(
                        f"launch of [{task_key}] failed; the launcher refused or failed (exit {lres.exit_code}):\n"
                        + "\n".join(lres.out[-10:] + lres.err[-10:])
                    )

    def CheckWorkflow(self, task: WorkflowTask|str, run: int|None=None):
        key = task._key if isinstance(task, WorkflowTask) else str(task)
        with AgentShell(self) as sh_remote:
            index_param = ""
            if run is not None:
                index_param = f"-a index={run}"
            sh_remote.Exec(
                f"./msm api check_workflow -a key={key} {index_param}",
                idle_timeout=IDLE_TIMEOUT, what="checking the workflow",
            )

    def GetResultSource(self, task: WorkflowTask|str, allow_globus: bool = True, check_exists: bool = False):
        key = task._key if isinstance(task, WorkflowTask) else str(task)
        result_path = AgentPaths.to_staged(root=self.home.GetPath())/f"{key}/results"
        if check_exists:
            agent_shell = AgentShell(self)
            with agent_shell as sh_remote:
                FLAG = "results exist"
                res = sh_remote.Exec(
                    f"[ -e {result_path} ] && echo '{FLAG}'", history=True, quiet=True,
                    idle_timeout=PROBE_TIMEOUT, what="checking for results",
                )
                assert FLAG in res.out, f"results not found at [{self.home.ReplacePathWith(result_path).address}]"

        if self.globus_uuid is not None and allow_globus:
            src = GlobusSource(endpoint=self.globus_uuid, path=result_path).AsSource()
        else:
            src = self.home.ReplacePathWith(result_path)
        return src
