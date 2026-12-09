from pathlib import Path
import time
import shutil
import filecmp
import traceback
import re
import json
import os

from .logging import Log
from .constants import AgentPaths
from .agents import Agent
from .models.libraries import ContextPath, ContextData, ExecutionContext, ExecutionResult
from .models.libraries import DataInstance, DataTypeLibrary, TransformInstance, TransformInstanceLibrary
from .models.paths import PathMap
from .models.solver import Dependency, Endpoint
from .hashing import KeyGenerator
from .models.workflow import WorkflowTask, METADATA_FILE, BIND_FILE
from .models.workflow.payload import member_token, output_file_name, zero_file_name
from .caching.layout import default_cache_root, staging_dir
from .env import Environment, Rootfs
from .models.lineage import ArityMismatchError, LinPayload, MissingInstanceError
from .coms.via_file_watcher import RemoteShell

_RELAY_MIN_SIZE = 100_000
_ELF_MAGIC = b"\x7fELF"
_MACHO_MAGICS = (b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf")

def _assert_real_relay(path: Path, architecture: str, system: str):
    if not path.exists():
        raise AssertionError(
            f"relay binary not found in image at [{path}] for platform [{architecture}-{system}]"
        )
    size = path.stat().st_size
    with open(path, "rb") as f:
        magic = f.read(4)
    if system == "darwin":
        kind, ok_magic = "Mach-O", magic in _MACHO_MAGICS
    else:
        kind, ok_magic = "ELF", magic == _ELF_MAGIC
    if not (ok_magic and size > _RELAY_MIN_SIZE):
        raise AssertionError(
            f"relay binary at [{path}] looks like a stub or is corrupted "
            f"(expected {kind} magic, size>{_RELAY_MIN_SIZE}B; got "
            f"magic={magic.hex()} size={size}B). This means the metasmith "
            f"image itself is bad -- most likely a stale locally-cached "
            f"image tag. Try a fresh `docker pull <image>` / re-deploy, or "
            f"rebuild via dev.sh if this is a dev image."
        )

def DeployFromContainer(workspace: Path, architecture: str, system: str):
    deploy_root = workspace
    Log.Info(f"deploying to [{deploy_root}]")
    architecture = architecture.lower()
    system = system.lower()
    Log.Info(f"platform [{architecture}/{system}]")
    SUPPORTED_ARCHITECTURES = {"x86_64", "arm64"}
    SUPPORTED_SYSTEMS = {"linux", "darwin"}
    assert architecture in SUPPORTED_ARCHITECTURES, f"[{architecture}] not supported, valid architectures are [{SUPPORTED_ARCHITECTURES}]"
    assert system in SUPPORTED_SYSTEMS, f"[{system}] not supported, valid operating systems are [{SUPPORTED_SYSTEMS}]"

    if not deploy_root.exists():
        deploy_root.mkdir(parents=True, exist_ok=True)
    folders = [
        "relay",
    ]
    for p in folders:
        (deploy_root/p).mkdir(parents=True, exist_ok=True)

    relay_server = Path(f"/app/msm_relay.{architecture}-{system}")
    relay_server_dest = deploy_root/"relay/msm_relay"
    Log.Info(f"deploying relay server to [{relay_server_dest}]")
    _assert_real_relay(relay_server, architecture, system)
    if not (relay_server_dest.exists() and filecmp.cmp(relay_server, relay_server_dest, shallow=False)):
        relay_server_dest.parent.mkdir(parents=True, exist_ok=True)
        # Copied beside and renamed over: writing into the binary a live watcher runs from fails with ETXTBSY.
        staged = relay_server_dest.with_name(f".{relay_server_dest.name}.{os.getpid()}")
        shutil.copy(relay_server, staged)
        os.replace(staged, relay_server_dest)

    Log.Info("deployment complete")

_MEMORY_UNITS = {"B": 1/1024**3, "KB": 1/1024**2, "MB": 1/1024, "GB": 1, "TB": 1024, "PB": 1024**2}


def _memory_gb(text: str) -> int | None:
    m = re.fullmatch(r"\s*([\d.]+)\s*([KMGTP]?B)?\s*", text)
    if m is None: return None
    return max(1, int(float(m.group(1)) * _MEMORY_UNITS[m.group(2) or "GB"]))


def _parse_path(
    p: Path,
    *,
    agent_home: str,
    external_cwd: Path,
    task_key: str,
    container_override: Path | None = None,
) -> ContextPath:
    _ = external_cwd
    path_map = PathMap(extern_home=Path(agent_home), task_key=task_key)
    return path_map.Parse(p, container_override=container_override)


def _as_home_rooted(path_map: PathMap, p: Path) -> Path | None:
    if not p.is_absolute() or path_map.host_local:
        return None
    if p.is_relative_to(AgentPaths.HOME_ROOT):
        return None
    if path_map.extern_home == AgentPaths.HOME_ROOT:
        return None
    if not p.is_relative_to(path_map.extern_home):
        return None
    return path_map.ExternalToLocal(p)


def FailureExitCode(results: list[ExecutionResult], context) -> int:
    # A protocol that names its own failure (137 for a sized-out binner) outranks
    # whatever its commands exited with.
    named = [r.exit_code for r in results if r.exit_code]
    return named[-1] if named else context.FailureExitCode()


def ExecuteStep(
    step,
    agent,
    shell,
    external_cwd: Path,
    task_key: str,
    lineages: list,
    input_by_dep: dict,
    dep2output: list,
    params: dict,
    host_local: bool = False,
    slot_channels: dict[str, str]|None = None,
    cache_meta: "StepCacheMeta|None" = None,
) -> ExecutionResult:
    from .models.workflow import WorkflowStep
    assert isinstance(step, WorkflowStep)

    agent_home = str(agent.home.GetPath())
    path_map = PathMap(
        extern_home=Path(agent_home),
        task_key=task_key,
        extern_cwd=external_cwd,
        host_local=host_local,
    )
    def _shorten_home(s: str):
        return s.replace(agent_home, "{agent_home}")

    step_name = f"{step.transform.name}:{step.transform.GetKey()}"
    alldep2output = {d: e for x in dep2output for d, e in x.items()}

    def _status(p: ContextPath):
        return "✓" if p.local.exists() else "X"
    def _staged(p: Path) -> ContextPath:
        # Codegen replaced the staged symlink with a real copy when the task
        # runs in scratch. Read that copy, not the source.
        copy = ContextPath.ForOutput(p.name, path_map)
        if copy.local.exists() and not copy.local.is_symlink():
            return copy
        return path_map.Parse(p)
    def _get_formatted_size(p: Path):
        if not p.exists():
            return "/"
        try:
            size_bytes = p.stat().st_size
            for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
                if size_bytes < 1024.0:
                    return f"{size_bytes:0.2f} {unit}"
                size_bytes /= 1024.0
            return f"{size_bytes:0.2f} PB"
        except:
            return "/"
    inputs: list[dict[Dependency, ContextData]] = []
    Log.Info("uses:")
    missing_input=False
    miscoordinated: list[tuple[Path, Path]] = []
    ordered_input_deps = list(step.transform.model.requires)
    for batch, batch_lineage in enumerate(lineages):
        if len(lineages)>1:
            Log.Info(f"  > batch [{batch+1}]:")
        g: dict[Dependency, ContextData] = {}
        file_groups: list = batch_lineage.get(LinPayload.FILES_KEY, [])
        files_by_dep_key: dict[str, list] = {
            dep.key: list(fnames)
            for dep, fnames in zip(ordered_input_deps, file_groups)
        }
        # PROV rides the same positional shape as FILES and is built from one
        # value in one closure with it, so the same zip routes it. Absent for a
        # step with no inputs, and for a payload written before v4 -- absent
        # means "not captured", never "no ancestors".
        prov_groups: list = batch_lineage.get(LinPayload.PROV_KEY, [])
        prov_by_dep_key: dict[str, list] = {
            dep.key: list(maps)
            for dep, maps in zip(ordered_input_deps, prov_groups)
        }
        for dep in ordered_input_deps:
            insts = input_by_dep.get(dep, [])
            if len(insts)==0:
                continue
            e = insts[0].dtype
            inst_names = {x.dtype_name for x in insts}
            Log.Info(f"    [{e.key} {'/'.join(inst_names)}] at:")
            file_names = files_by_dep_key.get(dep.key, [])
            input_group = [_staged(Path(p)) for p in file_names]
            for p in input_group:
                if not p.local.exists():
                    missing_input = True
                    alt = _as_home_rooted(path_map, p.local)
                    if alt is not None:
                        miscoordinated.append((p.local, alt))
                Log.Info(_shorten_home(f"        {_status(p)} [{_get_formatted_size(p.local)}] [{p.local}]"))
            prov = prov_by_dep_key.get(dep.key, [])
            if prov and len(prov) != len(input_group):
                # Structural alignment gone wrong is worse than no alignment:
                # a mispaired provenance answers confidently and wrongly, which
                # is the failure this whole mechanism exists to remove. Drop it
                # and say so, rather than let a reordering upstream turn into a
                # silently mislabelled result.
                Log.Warn(
                    f"provenance arity [{len(prov)}] != input arity "
                    f"[{len(input_group)}] for dep [{dep.key}]; dropping "
                    "provenance for this slot rather than mispairing it"
                )
                prov = []
            g[dep] = ContextData(
                input_group=input_group,
                endpoint=e,
                type_name=insts[0].dtype_name,
                provenance=prov,
            )
        inputs.append(g)
    if missing_input:
        for host_view, home_view in miscoordinated:
            m = (
                f"input [{host_view}] is a HOST path under the agent home, "
                f"and [{home_view}] is the same file as this container sees "
                "it. If that one exists, the file was never missing -- an "
                "address reached the FILES manifest in host coordinates and "
                "this container has no mount for it."
            )
            Log.Error(m)
            Log.Info(m)
        m = "detected missing inputs, stopping"
        Log.Error(m)
        Log.Info(m)
        return ExecutionResult(False)

    groups = step.transform.model.produces
    fork = len(groups) > 1
    output_slots: dict[str, tuple[int, int]] = {}

    def _get_output_paths(key: Dependency, i: int, batch: int):
        found = False
        for branch, d2e in enumerate(dep2output):
            if key in d2e:
                dtype = d2e[key]
                found = True
                break
        if fork:
            # A fork's product is named outside every group's glob. Once the
            # task reports which groups it wrote, each of them gets a pointer
            # under its own name (point_fork_groups).
            dtype = dtype if found else Endpoint(set(key.properties))
            name = output_file_name(lineages[batch], dtype, batch=batch, item=i, branch=-1)
            output_slots[name] = (batch, i)
            return ContextPath.ForOutput(name, path_map)
        assert found, f"[{key}] not found in [{dep2output}]"
        name = output_file_name(
            lineages[batch], dtype, batch=batch, item=i, branch=branch
        )
        return ContextPath.ForOutput(name, path_map)

    if len(agent.setup_commands)>0:
        Log.Info("setup commands for external shell:")
        for line in agent.setup_commands:
            Log.Info(f"    {line}")

    _slot_channels = slot_channels or {}
    slot_keys: dict[Dependency, str] = {}
    _chans: list[str] = []
    for dep in step.transform.model.requires:
        chan = _slot_channels.get(dep.key)
        if chan is None:
            continue
        slot_keys[dep] = chan
        _chans.append(chan)
    _seen: dict[str, int] = {}
    for chan in _chans:
        _seen[chan] = _seen.get(chan, 0) + 1
    ambiguous_slots = {c for c, n in _seen.items() if n > 1}

    def _get_staging_dir(batch: int) -> ContextPath:
        external = staging_dir(
            default_cache_root(Path(agent_home)), step.transform.name, member_token(lineages[batch]),
        )
        seen = external if host_local else path_map.ExternalToLocal(external)
        return ContextPath(local=seen, external=external, container=seen)

    _rootfs = params.get("rootfs") or getattr(agent, "rootfs", Rootfs.AUTO)
    params = {k: v for k, v in params.items() if k != "rootfs"}

    context = ExecutionContext(
        _inputs=inputs,
        _get_output_paths=_get_output_paths,
        external_shell=shell,
        external_cwd=external_cwd,
        external_agent_home=Path(agent_home),
        _environment=Environment(
            image="", runtime=agent.runtime, gpu_args=list(agent.gpu_args),
            rootfs=_rootfs, native=agent.native,
        ),
        params=params,
        _slot_keys=slot_keys,
        _ambiguous_slots=ambiguous_slots,
        _get_staging_dir=_get_staging_dir,
        _alias=step.transform.remap,
        _members=dict(zip(step.transform.bare.model.variadics, step.transform.model.members)) if step.transform.bare else {},
    )
    BREAK_LENGTH = 60
    Log.Info(f">>> executing")
    Log.Info(f">>> protocol "+">"*BREAK_LENGTH)

    def on_exit(result: ExecutionResult, message: str|None=None):
        Log.Info(f"<<< protocol "+"<"*BREAK_LENGTH)
        Log.Info(f"<<< [{step_name}] {message}")
        empty = False
        if sum(len(x) for x in result.manifest)==0:
            Log.Warn(f"no registered outputs")
            result.manifest = [{}]
            empty = True
        seen_deps: set[Dependency] = set()
        for i, manifest in enumerate(result.manifest):
            if empty: break
            if len(manifest)>0:
                Log.Info(f"branch [{i+1}] of [{len(result.manifest)}]")
            for d, p in manifest.items():
                if not p.exists(): continue
                e = alldep2output[d]
                insts = step.dependency_map[d]
                inst_names = {x.dtype_name for x in insts}
                Log.Info(f"    ✓ [{_get_formatted_size(p)}] [{e.key} {'/'.join(inst_names)}] produced at [{_shorten_home(str(p))}]")
                seen_deps.add(d)
        missings = []
        for i, g in enumerate(step.transform.model.produces):
            mg = []
            seen = False
            for d in g:
                if d in seen_deps:
                    seen = True
                    continue
                insts = step.dependency_map.get(d, [])
                inst_names = {x.dtype_name for x in insts}
                iname = '/'.join(inst_names) if len(inst_names)>0 else "no expected instances"
                # Naming the missing file can itself fail -- context.Output routes
                # through the lineage entry, which is exactly what is broken when a
                # member was never routed. This runs from the `except` arm, so a
                # raise here replaces the transform's real error with this one and
                # the log says only "failed with error".
                try:
                    where = str(context.Output(d).local)
                except Exception as _e:
                    where = f"<could not name output: {_e}>"
                mg.append(f"    X branch [{i+1}] [{where}] [{iname}]")
            if seen: missings.append(mg)
        if any(len(g)>0 for g in missings):
            Log.Info(f"missing outputs:")
            for m in [m for g in missings for m in g]:
                Log.Info(m)
    try:
        results = step.transform.protocol(context)
        if not isinstance(results, list):
            results = [results]
        results = [context.Translate(r) for r in results]
        for i, result in enumerate(results):
            if len(results)>1:
                Log.Info(f"batch [{i+1}] of [{len(results)}]")
            on_exit(result, f"reports {'success' if result.success else 'failure'}")
        success = any(r.success for r in results)
        if fork and success and not point_fork_groups(groups, results, dep2output, lineages, output_slots):
            success = False
            for r in results:
                r.success = False
        if cache_meta is not None:
            _promote(cache_meta, lineages, results)
        if success: Path(".command.success").touch()
        return ExecutionResult(success, exit_code=None if success else FailureExitCode(results, context))
    except Exception as e:
        on_exit(ExecutionResult(False), "failed with error")
        Log.Error(f"error while executing transform [{step_name}]")
        Log.Error(str(e))
        with open("traceback.temp", "w") as f:
            traceback.print_tb(e.__traceback__, file=f)
        with open("traceback.temp", "r") as f:
            Log.Error(f.read()[:-1])
        return ExecutionResult(False, exit_code=context.FailureExitCode())


def _promote(cache_meta, lineages: list, results: list) -> None:
    # The member keys came in on the payload; the products are in cwd. A
    # protocol that answered once for a whole batch answered for every member.
    from .caching.layout import default_cache_root
    from .caching.promote import promote_members

    if len(results) == len(lineages):
        successes = [bool(r.success) for r in results]
    else:
        successes = [any(r.success for r in results)] * len(lineages)
    try:
        records = promote_members(
            cwd=Path.cwd(),
            entries=lineages,
            meta=cache_meta,
            cache_root=default_cache_root(AgentPaths.HOME_ROOT),
            successes=successes,
        )
    except Exception as e:
        Log.Warn(f"cache promote failed: {e}")
        return
    for r in records:
        Log.Info(f"cache [{r['status']}] member [{r['member'] + 1}] key [{r['key'][:12]}]")

def point_fork_groups(
    groups: list, results: list[ExecutionResult], dep2output: list, lineages: list,
    output_slots: dict[str, tuple[int, int]],
) -> bool:
    # Each group a fork task wrote gets a pointer to its products under that
    # group's own name, so each group's glob posts only what was written for it.
    ok = True
    moved: dict[Path, Path] = {}
    for r_i, result in enumerate(results):
        if not result.success:
            continue
        entries = [e for e in result.manifest if e]
        if not entries:
            Log.Error("a fork task must write at least one of its groups, and this one wrote none")
            ok = False
        at: dict[Dependency, Path] = {}
        for entry in entries:
            matches = [g for g, deps in enumerate(groups) if set(entry) == set(deps)]
            missing = [d for d, p in entry.items() if not moved.get(Path(p), Path(p)).exists()]
            clash = [d for d, p in entry.items() if at.setdefault(d, Path(p)) != Path(p)]
            if not matches or missing or clash:
                Log.Error(
                    f"manifest entry {sorted(str(d) for d in entry)} is not one whole declared group"
                    + (f", and names missing files for {sorted(str(d) for d in missing)}" if missing else "")
                    + (f", and names a second path for {sorted(str(d) for d in clash)}" if clash else "")
                )
                ok = False
                continue
            g = matches[0]
            for d, p in entry.items():
                e = dep2output[g].get(d) if g < len(dep2output) else None
                if e is None:
                    continue
                src = moved.get(Path(p), Path(p))
                batch, item = output_slots.get(Path(p).name, (r_i if len(results) > 1 else 0, 0))
                dst = src.parent/output_file_name(lineages[batch], e, batch=batch, item=item, branch=g)
                if dst.exists() or dst.is_symlink():
                    continue
                if Path(p) not in moved:
                    src.rename(dst)
                    moved[Path(p)] = dst
                elif src.is_dir():
                    dst.symlink_to(src.name)
                else:
                    os.link(src, dst)
        # A group the member did not write still emits on its optional
        # outputs, as an empty marker, so early release learns it is empty.
        written = {g for e in entries for g, deps in enumerate(groups) if set(e) == set(deps)}
        batches = [r_i] if len(results) == len(lineages) else range(len(lineages))
        for batch in batches:
            for g, d2e in enumerate(dep2output):
                if g in written:
                    continue
                for e in d2e.values():
                    (Path.cwd()/zero_file_name(lineages[batch], e, batch=batch, branch=g)).touch()
    return ok


def resolve_step_inputs(step, dep_in_raw: dict, inst_lookup: dict, sar: dict):
    """Turn the instance ids the compiler wrote into `din` back into instances.

    The two sides speak different id spaces and only sometimes notice. `din` is written
    AFTER the cache pass rewrites each instance's id into its cache SLOT id; the plan this
    agent reloads from disk was serialised BEFORE that pass. `inst_lookup` is therefore
    keyed on archetype ids, and for a step whose input was produced by another step in the
    same plan the two sets never intersect.

    The step's own dependency map is the list the compiler built `din` from, so it is the
    right answer whenever the ids do not resolve -- and the arity check still holds by
    construction, because it is the same list the arity was measured on. The `produces`
    path has always fallen back this way for the mirror-image mismatch; this is the same
    fallback on the side that used to raise instead.
    """
    input_by_dep: dict = {}
    for dep in step.transform.model.requires:
        ids = dep_in_raw.get(dep.key, [])
        resolved = [inst_lookup[k] for k in ids if k in inst_lookup]
        if not resolved and ids:
            resolved = list(step.dependency_map.get(dep, []))
        if not resolved and ids:
            raise MissingInstanceError(
                instance_id=ids[0] if ids else None,
                dep_key=dep.key,
            )
        if dep.key in sar and len(resolved) != sar[dep.key]:
            raise ArityMismatchError(
                expected=sar[dep.key],
                actual=len(resolved),
                dep_key=dep.key,
            )
        input_by_dep[dep] = resolved
    return input_by_dep


def StageAndRunTransform(workspace: Path, step_index: int, host: str, stage_root: Path|None=None):
    Log.Info(f"cwd [{os.getcwd()}]")
    cp_root = stage_root if stage_root is not None else AgentPaths.HOME_ROOT
    if stage_root is not None:
        Log.Info(f"reading control-plane from node-local stage [{stage_root}]")
    Log.Info(f"loading agent config")
    agent = Agent.Load(AgentPaths.to_definition(root=cp_root))
    agent_home = str(agent.home.GetPath())
    Log.Info(f"agent home [{agent_home}]")

    agent_env = Environment(image=agent.container, runtime=agent.runtime, native=agent.native)
    server_path = AgentPaths.to_local_relay_coms(root=AgentPaths.INTERNALS, host=host)
    if agent_env.needs_relay:
        MAX_WAIT = 3
        for i in range(MAX_WAIT):
            if server_path.exists(): break
            Log.Warn(f"waiting {i+1} of {MAX_WAIT} for relay to start")
            time.sleep(1)
        assert server_path.exists(), f"server not started [{server_path}]"

    Log.Info(f"connecting shell (relay={agent_env.needs_relay})")
    with agent_env.ConnectShell(server_path, agent.setup_commands) as shell:
        _paused = False
        class PausedStdOut:
            def __enter__(self):
                nonlocal _paused
                _paused = True
            def __exit__(self, *args):
                nonlocal _paused
                _paused = False
        
        def _make_listener(logger):
            def _listener(x: str):
                if _paused: return
                logger(x)
            return _listener
        shell.RegisterOnOut(_make_listener(Log.Info))
        shell.RegisterOnErr(_make_listener(Log.Error))

        with PausedStdOut():
            res = shell.Exec("pwd -P && sleep 1", history=True)
        assert len(res.out)==1, res
        external_cwd = Path(res.out[0])
        Log.Info(f"external cwd [{external_cwd}]")
        task_key = workspace.name
        task_path = AgentPaths.to_task(task_key, root=cp_root)
        Log.Info(f"loading task from [{task_path}]")
        task = WorkflowTask.Load(task_path, alt_data_paths=[AgentPaths.to_data(root=cp_root)])

        step = task.plan.steps[step_index-1]
        step_name = f"{step.transform.name}:{step.transform.GetKey()}"
        Log.Info(f"step [{step_index}:{step_name}]")

        params = {}

        # Open the channel from a driver's `RunWorkflow(params=...)` to a transform's
        # `context.params`. Without this there is NO such channel: that dict reaches
        # nextflow only, and `context.params` is built purely from `.command.metadata`
        # below, which carries just res/gpu/rootfs. So every `context.params.get(key,
        # default)` for a driver-supplied key silently returned its default.
        #
        # CAUTION this is why it survived two gates and a live campaign: a `.get` whose
        # DEFAULT equals the value the driver meant to pin is indistinguishable from a
        # delivered pin. metabat2's `--seed` read correctly (default 1 == pinned 1) while
        # `--minContig` used the transform's own 2500 against a pinned 1500 -- and 1500 is
        # what nf-core/mag uses, so a parity comparison was confounded by a 1000 bp
        # binning floor while the driver source plainly showed the pin.
        #
        # `workflow_ops`' `_parse` splits every key on `_` and nests it, which is correct
        # for a config selector (`process_array` -> `params.process.array`). So both
        # spellings are offered here: the nested dict as nextflow received it, and every
        # `_`-joined path, which is the spelling the driver wrote. The join is not a
        # perfect inverse -- `executor=dict(queueSize=4)` also yields `executor_queueSize`
        # -- but an extra key nobody reads costs nothing.
        #
        # Applied BEFORE the metadata block on purpose: cpus/memory/attempt/gpus/rootfs
        # describe what the executor actually granted, so a params file must never
        # override them.
        try:
            import yaml as _yaml
            _pf = workspace/AgentPaths.NXF_PARAMS
            if _pf.exists():
                with open(_pf) as f:
                    _raw = _yaml.safe_load(f) or {}
                def _flatten(d: dict, prefix: str = ""):
                    for k, v in d.items():
                        key = f"{prefix}_{k}" if prefix else str(k)
                        if isinstance(v, dict):
                            yield (key, v)
                            yield from _flatten(v, key)
                        else:
                            yield (key, v)
                if isinstance(_raw, dict):
                    params.update(dict(_flatten(_raw)))
                    Log.Info(f"params from [{AgentPaths.NXF_PARAMS}]: {sorted(k for k in params)}")
        except Exception as e:
            Log.Warn(f"could not read params from [{AgentPaths.NXF_PARAMS}]: {e}")

        raw_meta = {}
        try:
            with open(METADATA_FILE) as f:
                for l in f:
                    if l.endswith("\n"): l = l[:-1]
                    if len(l.strip()) == 0:
                        continue
                    if " " in l:
                        k, v = l.split(" ", maxsplit=1)
                    else:
                        k, v = l, ""
                    raw_meta[k] = v
                _vals = raw_meta.get("res", "").strip().split("/")
                for i, k in enumerate(["cpus", "memory", "attempt"]):
                    if i>=len(_vals): break
                    v = _vals[i]
                    if v.lower() == "null": continue
                    if k == "memory":
                        gb = _memory_gb(v)
                        if gb is not None: params[k] = gb
                        continue
                    try:
                        vals = re.findall(r"\d+", v)
                        if len(vals)==0: continue
                        v = int(vals[0])
                    except ValueError:
                        continue
                    params[k] = v
                if "gpu" in raw_meta:
                    try:
                        params["gpus"] = json.loads(raw_meta["gpu"])
                    except json.JSONDecodeError as e:
                        Log.Warn(f"could not parse gpu metadata [{raw_meta['gpu']}]: {e}")
                if raw_meta.get("rootfs"):
                    try:
                        params["rootfs"] = Rootfs.Parse(raw_meta["rootfs"])
                    except ValueError as e:
                        Log.Warn(f"ignoring unusable rootfs metadata: {e}")
        except Exception as e:
            Log.Error(f"failed to read [{METADATA_FILE}]: {e}")
        lin_raw = raw_meta.get("lin")
        if lin_raw:
            try:
                lin_payload = LinPayload.from_json(lin_raw)
                lineages = lin_payload.entries
            except ValueError as e:
                Log.Error(f"failed to parse v{LinPayload.VERSION} lin payload: {e}")
                return ExecutionResult(False)
        else:
            lineages = [{}]
        group_by_inst = step.group_by_instances
        if len(group_by_inst)==0:
            Log.Error(f"group_by dependency has no bound instances for step [{step_name}]")
            return ExecutionResult(False)
        _dtypes = {x.dtype for x in group_by_inst}
        if len(_dtypes)>1:
            Log.Warn(f"unexpected plural group by [{group_by_inst}]")
        group_by_inst = group_by_inst[0]
        inst_lookup: dict[str, DataInstance] = {}
        for insts in step.dependency_map.values():
            for inst in insts:
                for key in {inst.instance_id, inst._key, inst.legacy_key}:
                    inst_lookup[key] = inst

        fmt = int(raw_meta.get("fmt", "1"))
        dep_in_raw = {}
        dep_out_raw = []
        sar: dict[str, int] = {}
        if "sar" in raw_meta:
            try:
                sar = json.loads(raw_meta["sar"])
            except json.JSONDecodeError:
                Log.Warn("failed to parse sar (structural arity); skipping preflight")
        slk: dict[str, str] = {}
        if "slk" in raw_meta:
            try:
                slk = json.loads(raw_meta["slk"])
            except json.JSONDecodeError:
                Log.Warn("failed to parse slk (slot channels); provenance unavailable")
        if fmt >= 2 and "din" in raw_meta and "dot" in raw_meta:
            try:
                dep_in_raw = json.loads(raw_meta["din"])
                dep_out_raw = json.loads(raw_meta["dot"])
            except json.JSONDecodeError:
                Log.Warn("failed to parse metadata v2 dependency payload, falling back to legacy inp/out")
                fmt = 1

        input_by_dep: dict[Dependency, list[DataInstance]] = {}
        if fmt >= 2:
            input_by_dep = resolve_step_inputs(step, dep_in_raw, inst_lookup, sar)
        else:
            inp_keys = [x for x in raw_meta.get("inp", "").split(",") if len(x)>0]
            for dep, k in zip(step.transform.model.requires, inp_keys):
                resolved = [x for x in step.dependency_map.get(dep, []) if x.dtype.key == k]
                if not resolved:
                    raise MissingInstanceError(
                        instance_id=None,
                        dep_key=dep.key,
                    )
                input_by_dep[dep] = resolved
            for dep in step.transform.model.requires:
                if dep in input_by_dep:
                    continue
                input_by_dep[dep] = step.dependency_map.get(dep, [])

        dep2output: list[dict[Dependency, Endpoint]] = []
        if fmt >= 2:
            for i, dep_group in enumerate(step.transform.model.produces):
                dgroup = {}
                raw_group = dep_out_raw[i] if i < len(dep_out_raw) else {}
                for dep in dep_group:
                    ids = raw_group.get(dep.key, [])
                    resolved = [inst_lookup[k] for k in ids if k in inst_lookup]
                    if len(resolved) == 0:
                        resolved = step.ProductsOf(i, dep)
                    if len(resolved)==0:
                        continue
                    dgroup[dep] = resolved[0].dtype
                dep2output.append(dgroup)
        else:
            out_groups = raw_meta.get("out", "").split(";") if "out" in raw_meta else []
            for graw, dep_group in zip(out_groups, step.transform.model.produces):
                dgroup = {}
                for k, dep in zip(graw.split(","), dep_group):
                    insts = [x for x in step.dependency_map.get(dep, []) if x.dtype.key == k]
                    if len(insts)==0:
                        insts = step.dependency_map.get(dep, [])
                    if len(insts)==0:
                        continue
                    dgroup[dep] = insts[0].dtype
                dep2output.append(dgroup)
        cache_meta = None
        if "transform_key" in raw_meta:
            from .caching.promote import StepCacheMeta
            cache_meta = StepCacheMeta.from_raw(step_index, raw_meta)
        return ExecuteStep(
            step=step,
            agent=agent,
            shell=shell,
            external_cwd=external_cwd,
            task_key=task_key,
            lineages=lineages,
            input_by_dep=input_by_dep,
            dep2output=dep2output,
            params=params,
            host_local=not agent_env.needs_relay,
            slot_channels=slk,
            cache_meta=cache_meta,
        )
