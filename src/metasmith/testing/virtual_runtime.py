from __future__ import annotations

import json
import os
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from ..constants import AgentPaths
from ..models.lineage import LinPayload
from ..models.remote import Source
from ..models.workflow import NextflowProcessName
from ..models.workflow.steps import PULL_TRANSFORM
from ..models.workflow.payload import (
    Index,
    build_entry,
    given_index,
    merge_indexes,
    output_file_id,
    output_file_name,
    output_index,
    render_lin_line,
)


TRACE_ENV = "MSM_VIRTUAL_E2E_TRACE"
HOME_ENV = "MSM_VIRTUAL_AGENT_HOME"
HOST_ENV = "MSM_VIRTUAL_HOST"
FORCE_BOUNCE_ENV = "MSM_VIRTUAL_FORCE_BOUNCE"
IN_CONTAINER_ENV = "MSM_VIRTUAL_IN_CONTAINER"
# Comma-separated transform names whose invocations report FAILED. This runtime
# stubs the transform executor away, so a protocol that raises still reports
# success -- a declared failure is the only way to give it a dead step, and a
# dead step is what the driver's failure reporting has to be tested against.
FAIL_STEPS_ENV = "MSM_VIRTUAL_FAIL_STEPS"


def _trace_path() -> Path | None:
    raw = os.environ.get(TRACE_ENV)
    if not raw:
        return None
    return Path(raw)


def write_trace(event: dict[str, Any]) -> None:
    path = _trace_path()
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    row = dict(event)
    row.setdefault("ts", time.time())
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(row, separators=(",", ":")) + "\n")


def read_trace(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rows.append(json.loads(line))
    return rows


@dataclass
class VirtualE2ERuntime:
    root: Path
    host: str = "virtual-host"
    force_bounce: bool = False

    def __post_init__(self) -> None:
        self.root = self.root.resolve()
        self.home = self.root / "agent_home"
        self.bin_dir = self.root / "fake_bin"
        self.trace_file = self.root / "virtual_runtime.trace.jsonl"

    def setup(self, monkeypatch) -> "VirtualE2ERuntime":
        self.home.mkdir(parents=True, exist_ok=True)
        self.bin_dir.mkdir(parents=True, exist_ok=True)
        self._install_wrappers()
        self._install_bootstrap()
        self._install_agent_definition()

        old_path = os.environ.get("PATH", "")
        monkeypatch.setenv("PATH", f"{self.bin_dir}:{old_path}")
        monkeypatch.setenv(TRACE_ENV, str(self.trace_file))
        monkeypatch.setenv(HOME_ENV, str(self.home))
        monkeypatch.setenv(HOST_ENV, self.host)
        monkeypatch.setenv(FORCE_BOUNCE_ENV, "1" if self.force_bounce else "0")

        repo_root = Path(__file__).resolve().parents[3]
        src = repo_root / "src"
        old_pp = os.environ.get("PYTHONPATH", "")
        if old_pp:
            monkeypatch.setenv("PYTHONPATH", f"{src}:{old_pp}")
        else:
            monkeypatch.setenv("PYTHONPATH", str(src))

        return self

    def _write_wrapper(self, name: str, tool: str) -> None:
        path = self.bin_dir / name
        py = sys.executable
        path.write_text(
            "\n".join(
                [
                    "#!/usr/bin/env bash",
                    f'exec {py} -m metasmith.testing.virtual_runtime __tool__ {tool} "$@"',
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        path.chmod(0o755)

    def _install_wrappers(self) -> None:
        self._write_wrapper("docker", "docker")
        self._write_wrapper("nextflow", "nextflow")
        self._write_wrapper("msm_relay", "relay")
        self._write_wrapper("hostname", "hostname")
        self._write_wrapper("metasmith", "metasmith")

    def _install_bootstrap(self) -> None:
        lib = self.home / "lib"
        lib.mkdir(parents=True, exist_ok=True)
        bootstrap = lib / "msm_bootstrap"
        bootstrap.write_text(
            "\n".join(
                [
                    "#!/usr/bin/env bash",
                    "set -euo pipefail",
                    "TASK_DIR=$1",
                    "STEP=$2",
                    "HOST_NAME=$3",
                    'CWD=${4:-$(pwd -P)}',
                    'cd "$CWD"',
                    f'if [ "${{{IN_CONTAINER_ENV}:-0}}" = "1" ]; then',
                    f'  CMD="{IN_CONTAINER_ENV}=0 ${{{HOME_ENV}}}/lib/msm_bootstrap \"$TASK_DIR\" \"$STEP\" \"$HOST_NAME\" \"$CWD\""',
                    '  msm_relay --io "_metasmith/relay/$HOST_NAME" bounce "$CMD"',
                    "  exit $?",
                    "fi",
                    "msm_relay start --local",
                    'metasmith api execute_transform -a step_index="$STEP" -a workspace="$TASK_DIR" host=$(hostname)',
                    "msm_relay stop",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        bootstrap.chmod(0o755)

    def _install_agent_definition(self) -> None:
        from ..agents import Agent
        from ..env import Runtime

        agent = Agent(
            home=Source.FromLocal(self.home),
            runtime=Runtime.DOCKER,
            container="virtual/metasmith:test",
        )
        lib = self.home / "lib"
        lib.mkdir(parents=True, exist_ok=True)
        with open(lib / "agent.yml", "w", encoding="utf-8") as f:
            yaml.safe_dump(agent.Pack(), f)

    def parse_trace(self) -> list[dict[str, Any]]:
        return read_trace(self.trace_file)


def _parse_option_map(argv: list[str]) -> tuple[list[str], dict[str, str | bool]]:
    positional: list[str] = []
    opts: dict[str, str | bool] = {}
    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok.startswith("--"):
            if "=" in tok:
                k, v = tok.split("=", 1)
                opts[k] = v
                i += 1
                continue
            if i + 1 < len(argv) and not argv[i + 1].startswith("-"):
                opts[tok] = argv[i + 1]
                i += 2
            else:
                opts[tok] = True
                i += 1
            continue
        if tok.startswith("-"):
            if i + 1 < len(argv) and not argv[i + 1].startswith("-"):
                opts[tok] = argv[i + 1]
                i += 2
            else:
                opts[tok] = True
                i += 1
            continue
        positional.append(tok)
        i += 1
    return positional, opts


def cli_hostname(argv: list[str]) -> int:
    _ = argv
    print(os.environ.get(HOST_ENV, socket.gethostname()))
    return 0


def cli_metasmith(argv: list[str]) -> int:
    write_trace({"type": "metasmith_call", "argv": argv})
    return 0


def _docker_extract_command(argv: list[str]) -> tuple[str | None, list[str]]:
    if not argv:
        return None, []
    image: str | None = None
    cmd_start: int | None = None

    options_with_value = {
        "--platform",
        "-v",
        "--volume",
        "-w",
        "--workdir",
        "-e",
        "--env",
        "--mount",
        "--entrypoint",
        "-u",
        "--user",
        "--name",
        "--io",
    }

    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok in {"run", "--rm", "-it", "-i", "-t", "--network", "--network=host"}:
            i += 1
            continue
        if tok in options_with_value:
            i += 2
            continue
        if tok.startswith("--") and "=" in tok:
            i += 1
            continue
        if tok.startswith("-"):
            i += 1
            continue
        image = tok
        cmd_start = i + 1
        break
    if cmd_start is None:
        return image, []
    return image, argv[cmd_start:]


def cli_docker(argv: list[str]) -> int:
    if not argv:
        return 0
    sub = argv[0]

    if sub == "info":
        write_trace({"type": "docker_info"})
        return 0

    if sub in {"pull", "build", "inspect"}:
        write_trace({"type": f"docker_{sub}", "argv": argv[1:]})
        if sub == "inspect":
            print("0")
        return 0

    if sub == "run":
        image, cmd = _docker_extract_command(argv)
        write_trace({"type": "docker_run", "image": image, "cmd": cmd})
        if not cmd:
            return 0
        env = os.environ.copy()
        res = subprocess.run(cmd, check=False, env=env)
        return int(res.returncode)

    write_trace({"type": "docker_unknown", "argv": argv})
    return 0


def _load_task_from_workspace(workspace: Path):
    from ..models.workflow import WorkflowTask

    task_path = workspace / AgentPaths.INTERNALS / AgentPaths.TASK
    return WorkflowTask.Load(task_path, alt_data_paths=[AgentPaths.to_data()])


from ..models.workflow.grouping import select_for_key as _select_for_key


class StagedFiles:
    """What each plan instance put on the channel, and under what identity.

    Keyed on `instance_id`, which a step's produce instance and the downstream
    step's require instance share — the plan carries one produce instance per
    dependency however many samples run through it, so the per-sample
    distinction lives in the files, not the instances.
    """

    def __init__(self, given: list) -> None:
        self._by_instance: dict[str, list[tuple[Path, Index]]] = {}
        by_path = {inst.ResolvePath(): inst for inst in given}
        for inst in given:
            self._by_instance.setdefault(inst.instance_id, []).append(
                (inst.ResolvePath(), given_index(inst, by_path))
            )

    def record(self, inst, path: Path, index: Index) -> None:
        self._by_instance.setdefault(inst.instance_id, []).append((path, index))

    def of(
        self, insts, key_index: Index | None = None, common: set[str] | None = None,
    ) -> list[tuple[Path, Index]]:
        staged: list[tuple[Path, Index]] = []
        for inst in insts:
            made = self._by_instance.get(inst.instance_id)
            if made is None:
                # An input nothing upstream produced. Real Nextflow could not
                # have reached this task at all; stage the plan's placeholder so
                # the positional shape survives, and say so.
                write_trace({
                    "type": "unstaged_input",
                    "dtype_key": inst.dtype.key,
                    "instance_id": inst.instance_id,
                })
                made = [(inst.ResolvePath(), {inst.dtype.key: [inst.instance_id]})]
            staged.extend(made)
        if key_index is None:
            return staged
        # Orchestrator.group() keeps an item only where its index shares an
        # identity with the by-key's. A slot whose files carry no shared
        # identity at all is an aggregate — a reference database, a merged
        # product — and every member sees all of it.
        # An identity every member of the group carries -- the tool's own
        # environment, a reference every sample reads -- distinguishes nothing,
        # so it cannot be the join. What is left is what the by-key alone has.
        wanted = {i for ids in key_index.values() for i in ids} - (common or set())
        matching = [
            (p, ix)
            for p, ix in staged
            if wanted & {i for ids in ix.values() for i in ids}
        ]
        return matching or staged


def _write_metadata_file(step, invocation_dir: Path, lineages: list[dict[str, Any]]) -> None:
    from ..models.workflow import METADATA_FILE

    used = [step.dependency_map[d][0] for d in step.transform.model.requires if len(step.dependency_map.get(d, [])) > 0]
    produced = [
        [insts[0] for dep in dep_group if (insts := step.ProductsOf(g, dep))]
        for g, dep_group in enumerate(step.transform.model.produces)
    ]

    dep_in = {
        dep.key: [inst.instance_id for inst in step.dependency_map.get(dep, [])]
        for dep in step.transform.model.requires
    }
    dep_out = [
        {dep.key: [inst.instance_id for inst in step.ProductsOf(g, dep)] for dep in dep_group}
        for g, dep_group in enumerate(step.transform.model.produces)
    ]
    structure_arity = {
        dep.key: len(step.dependency_map.get(dep, []))
        for dep in list(step.transform.model.requires)
        + [d for group in step.transform.model.produces for d in group]
    }

    slot_channels = {
        dep.key: insts[0].dtype.key
        for dep in step.transform.model.requires
        if (insts := step.dependency_map.get(dep, []))
    }

    inp = ",".join(x.dtype.key for x in used)
    out = ";".join(",".join(x.dtype.key for x in group) for group in produced)

    with open(invocation_dir / METADATA_FILE, "w", encoding="utf-8") as f:
        f.write("res 1/1.GB/1\n")
        f.write(f"lin {render_lin_line(lineages)}\n")
        f.write("fmt 2\n")
        f.write(f"din {json.dumps(dep_in, separators=(',', ':'))}\n")
        f.write(f"dot {json.dumps(dep_out, separators=(',', ':'))}\n")
        f.write(f"sar {json.dumps(structure_arity, separators=(',', ':'))}\n")
        f.write(f"slk {json.dumps(slot_channels, separators=(',', ':'))}\n")
        f.write(f"par {len(step.group_by_instances)}\n")
        f.write(f"inp {inp}\n")
        f.write(f"out {out}\n")


def _manifest_name_for_target(target) -> str:
    spec = target.instance.dtype_name.replace("::", "-").replace(" ", "_")
    return f"{spec}.{target.instance.dtype.key}.{target.instance.instance_id}.json"


def _read_step_metas(workspace: Path) -> dict[int, "StepCacheMeta"]:
    from ..caching.promote import read_step_meta

    out = {}
    for meta_path in sorted(workspace.glob("workflow.step_*.meta")):
        meta = read_step_meta(meta_path)
        if meta is not None:
            out[meta.order] = meta
    return out


def _slot_ids(meta) -> dict[tuple[str, int], str]:
    return {
        (sf.get("dtype_key", ""), int(sf.get("branch_idx", 0))): sf.get("slot_id", "")
        for sf in (meta.slot_files if meta is not None else [])
    }


def _cache_root() -> Path | None:
    from ..caching.layout import default_cache_root

    if os.environ.get("METASMITH_CACHE", "1").lower() in {"0", "false", "off", "no"}:
        return None
    home = Path(os.environ.get(HOME_ENV, str(AgentPaths.HOME_ROOT)))
    return default_cache_root(home)


def _decide_member(entry: dict, meta, cache_root: Path | None):
    """The member's key and, when a shard can serve it, that shard.

    The same three calls the orchestrator makes through the helper; a
    runtime that answered the question its own way would be a second cache.
    """
    from ..caching.invocation import consumed_of, member_key, probe

    key_hex = "-"
    shard = None
    if cache_root is not None and meta is not None and meta.cacheable:
        consumed = consumed_of(entry, meta.channels)
        if consumed is not None:
            key = member_key(meta.transform_key, meta.signature, consumed)
            key_hex = key.hex()
            shard = probe(cache_root, key)
    entry[LinPayload.KEY_KEY] = key_hex
    return key_hex, shard


def _stage_hit(
    step, shard: Path, staged: StagedFiles, slot_ids: dict[tuple[str, int], str],
    produced_by_dep: dict[str, list[Path]],
) -> None:
    from ..caching.invocation import read_manifest

    manifest = read_manifest(shard) or {}
    lineage = manifest.get("lineage") or {}
    by_slot = {}
    for branch_idx, dep_group in enumerate(step.transform.model.produces):
        for dep in dep_group:
            insts = step.ProductsOf(branch_idx, dep)
            if insts:
                by_slot[(insts[0].dtype.key, branch_idx)] = insts[0]
    for f in manifest.get("files", []):
        out_inst = by_slot.get((f.get("dtype_key", ""), int(f.get("branch_idx", 0))))
        if out_inst is None:
            continue
        fpath = (shard / f["relpath"]).resolve()
        staged.record(
            out_inst,
            fpath,
            output_index(
                lineage,
                out_inst.dtype.key,
                output_file_id(
                    slot_ids.get((out_inst.dtype.key, int(f.get("branch_idx", 0))), out_inst.instance_id),
                    fpath.name,
                ),
            ),
        )
        produced_by_dep.setdefault(out_inst.dtype.key, []).append(fpath)


def _log_hit(workspace: Path, step, key_hex: str, shard: Path, entry: dict) -> None:
    from ..caching.promote import CACHE_HITS_LOG

    log = workspace / CACHE_HITS_LOG
    log.parent.mkdir(parents=True, exist_ok=True)
    with open(log, "a", encoding="utf-8") as f:
        f.write(json.dumps({
            "step": step.order,
            "step_name": step.transform.name,
            "key": key_hex,
            "shard": str(shard),
            "entry": {k: v for k, v in entry.items() if k != LinPayload.FILES_KEY},
        }, separators=(",", ":")) + "\n")


def cli_nextflow(argv: list[str]) -> int:
    write_trace({"type": "nextflow_call", "argv": argv})

    run_idx = None
    for i, tok in enumerate(argv):
        if tok == "run":
            run_idx = i
            break
    if run_idx is None or run_idx + 1 >= len(argv):
        return 1

    script = argv[run_idx + 1]
    _global_args = argv[:run_idx]
    run_args = argv[run_idx + 2 :]
    _pos, opts = _parse_option_map(run_args)

    host = str(opts.get("--hostName", os.environ.get(HOST_ENV, socket.gethostname())))
    output_name = str(opts.get("--output", "results"))

    workspace = Path.cwd()
    output_root = (workspace / output_name).resolve()
    output_root.mkdir(parents=True, exist_ok=True)

    task = _load_task_from_workspace(workspace)
    bootstrap = Path(os.environ.get(HOME_ENV, str(AgentPaths.HOME_ROOT))) / "lib/msm_bootstrap"

    staged = StagedFiles(task.plan.given)
    produced_by_dep: dict[str, list[Path]] = {}

    nxf_work = workspace / "nxf_work"
    nxf_work.mkdir(exist_ok=True)

    step_metas = _read_step_metas(workspace)
    cache_root = _cache_root()
    # One row per invocation, in the columns real nextflow writes for
    # `-with-trace`. The driver reads this file to learn what each task did,
    # so a runtime that cannot express a failed task cannot exercise how a
    # failure is reported.
    nxf_trace_rows: list[dict[str, Any]] = []
    declared_failures = {
        n.strip() for n in os.environ.get(FAIL_STEPS_ENV, "").split(",") if n.strip()
    }

    for step in task.plan.steps:
        meta = step_metas.get(step.order)
        step_slot_ids = _slot_ids(meta)

        # A step runs once per item on its by-channel, not once per plan
        # instance: the plan carries one produce instance however many samples
        # flow through it, so counting instances collapses a per-sample step
        # into a single task.
        group_insts = step.group_by_instances
        by_staged = staged.of(group_insts)
        group_total = max(1, len(by_staged))
        batch_size = max(1, int(step.transform.batch_size))
        by_ids = [{i for ids in ix.values() for i in ids} for _p, ix in by_staged]
        common_ids = set.intersection(*by_ids) if len(by_ids) > 1 else set()
        by_instance_ids = {inst.instance_id for inst in group_insts}

        for start in range(0, group_total, batch_size):
            end = min(group_total, start + batch_size)

            members: list[dict[str, Any]] = []
            key_of_member: list = []
            for key_idx in range(start, end):
                key_inst = group_insts[key_idx] if key_idx < len(group_insts) else None
                key_index = by_staged[key_idx][1] if key_idx < len(by_staged) else None
                slots: list[tuple[str, list[tuple[Path, Index]]]] = []
                for dep in step.transform.model.requires:
                    dep_insts = list(step.dependency_map.get(dep, []))
                    selected = _select_for_key(dep_insts, key_inst, key_idx)
                    dtype_key = selected[0].dtype.key if selected else dep.key
                    if any(i.instance_id in by_instance_ids for i in selected) and key_idx < len(by_staged):
                        # The by-slot carries the key item and nothing else:
                        # Orchestrator.group emits one tuple per by-key.
                        slots.append((dtype_key, [by_staged[key_idx]]))
                    else:
                        slots.append((dtype_key, staged.of(selected, key_index, common_ids)))
                entry = build_entry(slots)
                members.append(entry)
                key_of_member.append((key_inst, key_idx))

            # Decide every member of the batch before anything is submitted,
            # the way Orchestrator._route does; a hit is served from its shard
            # and never reaches bootstrap.
            misses: list[int] = []
            for m, entry in enumerate(members):
                key_hex, shard = _decide_member(entry, meta, cache_root)
                if shard is None:
                    misses.append(m)
                    continue
                write_trace({
                    "type": "cache_hit",
                    "step": step.order,
                    "step_name": step.transform.name,
                    "cache_key": key_hex,
                    "host": host,
                })
                _log_hit(workspace, step, key_hex, shard, entry)
                _stage_hit(step, shard, staged, step_slot_ids, produced_by_dep)
            if not misses:
                continue

            miss_entries = [members[m] for m in misses]
            invocation_dir = nxf_work / f"step_{step.order:02}" / f"batch_{start:04}_{end:04}"
            invocation_dir.mkdir(parents=True, exist_ok=True)
            _write_metadata_file(step, invocation_dir, miss_entries)

            dep_arity = {
                dep.key: len(step.dependency_map.get(dep, []))
                for dep in list(step.transform.model.requires)
                + [d for group in step.transform.model.produces for d in group]
            }
            write_trace(
                {
                    "type": "bootstrap_call",
                    "step": step.order,
                    "step_name": step.transform.name,
                    "batch_start": start,
                    "batch_end": start + len(misses),
                    "host": host,
                    "dep_arity": dep_arity,
                    "sample_arity": len(step.group_by_instances),
                }
            )

            if step.transform.name in declared_failures:
                returncode = 1
                write_trace(
                    {
                        "type": "declared_failure",
                        "step": step.order,
                        "step_name": step.transform.name,
                    }
                )
            else:
                env = os.environ.copy()
                env[IN_CONTAINER_ENV] = "1" if env.get(FORCE_BOUNCE_ENV, "0") == "1" else "0"
                res = subprocess.run(
                    [str(bootstrap), str(workspace), str(step.order), host],
                    cwd=invocation_dir,
                    env=env,
                    check=False,
                    capture_output=True,
                    text=True,
                )
                returncode = int(res.returncode)
                write_trace(
                    {
                        "type": "bootstrap_result",
                        "step": step.order,
                        "code": returncode,
                        "stdout_tail": res.stdout[-500:],
                        "stderr_tail": res.stderr[-500:],
                    }
                )
            nxf_trace_rows.append({
                "task_id": len(nxf_trace_rows) + 1,
                "hash": f"{step.order:02x}/{start:06x}",
                "name": NextflowProcessName(step.order, step.transform.name),
                "status": "COMPLETED" if returncode == 0 else "FAILED",
                "exit": returncode,
            })
            if returncode != 0:
                # The shipped local preset ends its errorStrategy in `ignore`,
                # so a failed task leaves a FAILED row behind and the run
                # carries on without it. Aborting here would make this runtime
                # the one place a dead step stops the workflow.
                continue

            for member_idx, m in enumerate(misses):
                entry = members[m]
                _key_inst, key_idx = key_of_member[m]
                for branch_idx, dep_group in enumerate(
                    step.transform.model.produces
                ):
                    for dep in dep_group:
                        insts = step.ProductsOf(branch_idx, dep)
                        if not insts:
                            continue
                        out_inst = _select_for_key(insts, _key_inst, key_idx)[0]
                        ext = out_inst.dtype.GetPreferredFileExtension()
                        pattern = (
                            f"{member_idx + 1}-*-{branch_idx + 1}."
                            f"*-{out_inst.dtype.key}{ext}"
                        )
                        files = sorted(invocation_dir.glob(pattern))
                        if len(files) == 0:
                            synth = invocation_dir / output_file_name(
                                entry,
                                out_inst.dtype,
                                batch=member_idx,
                                item=0,
                                branch=branch_idx,
                            )
                            synth.write_text(
                                f"virtual output for step {step.order} "
                                f"{out_inst.dtype.key}\n",
                                encoding="utf-8",
                            )
                            files = [synth]
                            write_trace(
                                {
                                    "type": "virtual_output_synthesized",
                                    "step": step.order,
                                    "dep_key": out_inst.dtype.key,
                                    "path": str(synth),
                                }
                            )
                        for fpath in files:
                            staged.record(
                                out_inst,
                                fpath.resolve(),
                                output_index(
                                    entry,
                                    out_inst.dtype.key,
                                    output_file_id(
                                        step_slot_ids.get(
                                            (out_inst.dtype.key, branch_idx),
                                            out_inst.instance_id,
                                        ),
                                        fpath.name,
                                    ),
                                ),
                            )
                            produced_by_dep.setdefault(
                                out_inst.dtype.key, []
                            ).append(fpath.resolve())

            # What the task's own bootstrap does once the protocol has run:
            # promote every member under the key it was handed. `cli_metasmith`
            # runs no protocol, so the runtime calls the same function itself.
            if meta is not None and cache_root is not None:
                from ..caching.promote import promote_members

                promote_members(
                    cwd=invocation_dir,
                    entries=miss_entries,
                    meta=meta,
                    cache_root=cache_root,
                    successes=[True] * len(miss_entries),
                )

    sample_free = task.SampleFreeOrders()
    for target in task.plan.targets:
        dep_key = target.instance.dtype.key
        sources = produced_by_dep.get(dep_key, [])
        if not sources:
            continue

        # The publish directory and the published basename both take the
        # codegen's spelling (nextflow_codegen's `wf_output` block). A prefix
        # invented here would put the results library in a filename space no
        # other runtime uses, and the collector resolves published files by
        # basename.
        out_dir = output_root / target.name.replace(" ", "_").replace("::", "-")
        if target.producing_step.order in sample_free:
            group = "envs" if target.producing_step.transform.name == PULL_TRANSFORM else AgentPaths.RESULTS_REFERENCES
            out_dir = output_root / group / out_dir.name
        out_dir.mkdir(parents=True, exist_ok=True)
        for src in sources:
            dest = out_dir / src.name
            if src.is_dir():
                shutil.copytree(src, dest, symlinks=True, dirs_exist_ok=True)
            else:
                shutil.copy2(src, dest)

    for k in ["-with-report", "-with-dag", "-with-timeline", "-with-trace"]:
        v = opts.get(k)
        if isinstance(v, str):
            p = Path(v)
            p.parent.mkdir(parents=True, exist_ok=True)
            if k == "-with-report":
                p.write_text("<html><body>virtual nextflow report</body></html>\n", encoding="utf-8")
            elif k == "-with-trace":
                cols = ["task_id", "hash", "name", "status", "exit"]
                lines = ["\t".join(cols)]
                lines += [
                    "\t".join(str(row[c]) for c in cols) for row in nxf_trace_rows
                ]
                p.write_text("\n".join(lines) + "\n", encoding="utf-8")
            else:
                p.write_text("virtual\n", encoding="utf-8")

    if "-log" in _global_args:
        idx = _global_args.index("-log")
        if idx + 1 < len(_global_args):
            lp = Path(_global_args[idx + 1])
            lp.parent.mkdir(parents=True, exist_ok=True)
            lp.write_text("virtual nextflow log\n", encoding="utf-8")

    write_trace({"type": "nextflow_done", "script": script, "workspace": str(workspace)})
    return 0


def _relay_paths(host: str) -> tuple[Path, Path, Path, Path]:
    root = Path("_metasmith") / "relay"
    watcher = root / host
    pidf = root / f"{host}.pid"
    stopf = root / f"{host}.stop"
    logf = root / f"{host}.log"
    return watcher, pidf, stopf, logf


def _relay_daemon(watcher: Path, stopf: Path, logf: Path) -> int:
    watcher.mkdir(parents=True, exist_ok=True)
    logf.parent.mkdir(parents=True, exist_ok=True)

    def _log(msg: str) -> None:
        with open(logf, "a", encoding="utf-8") as f:
            f.write(msg + "\n")

    _log("relay daemon started")
    while not stopf.exists():
        starts = sorted(watcher.glob("*.start"))
        for startf in starts:
            stem = startf.stem
            outp = watcher / f"{stem}.out"
            errp = watcher / f"{stem}.err"
            donep = watcher / f"{stem}.done"
            script = startf.read_text(encoding="utf-8")
            startf.unlink(missing_ok=True)
            proc = subprocess.run(
                ["bash", "-lc", script],
                capture_output=True,
                text=True,
                check=False,
            )
            outp.write_text(proc.stdout or "", encoding="utf-8")
            errp.write_text(proc.stderr or "", encoding="utf-8")
            donep.write_text(str(proc.returncode), encoding="utf-8")
            write_trace(
                {
                    "type": "relay_job",
                    "watcher": str(watcher),
                    "job": stem,
                    "returncode": int(proc.returncode),
                }
            )
        time.sleep(0.05)

    _log("relay daemon stopped")
    return 0


def cli_relay(argv: list[str]) -> int:
    if not argv:
        return 0

    if argv[0] == "--io":
        if len(argv) < 4:
            return 1
        io_path = Path(argv[1])
        action = argv[2]
        if action != "bounce":
            return 1
        cmd = argv[3]
        write_trace({"type": "relay_bounce", "io": str(io_path), "cmd": cmd})
        env = os.environ.copy()
        env[IN_CONTAINER_ENV] = "0"
        res = subprocess.run(cmd, shell=True, check=False, env=env)
        return int(res.returncode)

    command = argv[0]
    host = os.environ.get(HOST_ENV, socket.gethostname())
    watcher, pidf, stopf, logf = _relay_paths(host)

    if command == "start":
        watcher.mkdir(parents=True, exist_ok=True)
        stopf.unlink(missing_ok=True)
        if pidf.exists():
            try:
                old_pid = int(pidf.read_text(encoding="utf-8").strip())
                os.kill(old_pid, 0)
                write_trace({"type": "relay_start", "host": host, "watcher": str(watcher), "status": "already_running"})
                return 0
            except Exception:
                pidf.unlink(missing_ok=True)

        proc = subprocess.Popen(
            [sys.executable, "-m", "metasmith.testing.virtual_runtime", "__tool__", "relay-daemon", str(watcher), str(stopf), str(logf)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        pidf.write_text(str(proc.pid), encoding="utf-8")
        write_trace({"type": "relay_start", "host": host, "watcher": str(watcher), "pid": proc.pid})
        return 0

    if command == "stop":
        stopf.parent.mkdir(parents=True, exist_ok=True)
        stopf.write_text("1", encoding="utf-8")
        if pidf.exists():
            try:
                pid = int(pidf.read_text(encoding="utf-8").strip())
                for _ in range(40):
                    try:
                        os.kill(pid, 0)
                        time.sleep(0.05)
                    except ProcessLookupError:
                        break
                else:
                    os.kill(pid, signal.SIGTERM)
            except Exception:
                pass
            pidf.unlink(missing_ok=True)
        write_trace({"type": "relay_stop", "host": host, "watcher": str(watcher)})
        return 0

    if command == "logs":
        if logf.exists():
            sys.stdout.write(logf.read_text(encoding="utf-8"))
        write_trace({"type": "relay_logs", "host": host})
        return 0

    write_trace({"type": "relay_unknown", "argv": argv})
    return 0


def main() -> int:
    if len(sys.argv) < 3 or sys.argv[1] != "__tool__":
        print("usage: python -m metasmith.testing.virtual_runtime __tool__ <tool> [args...]", file=sys.stderr)
        return 2

    tool = sys.argv[2]
    argv = sys.argv[3:]

    if tool == "docker":
        return cli_docker(argv)
    if tool == "nextflow":
        return cli_nextflow(argv)
    if tool == "relay":
        return cli_relay(argv)
    if tool == "relay-daemon":
        if len(argv) != 3:
            return 2
        return _relay_daemon(Path(argv[0]), Path(argv[1]), Path(argv[2]))
    if tool == "hostname":
        return cli_hostname(argv)
    if tool == "metasmith":
        return cli_metasmith(argv)

    print(f"unknown tool [{tool}]", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
