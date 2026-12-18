from __future__ import annotations

import json
import shutil
from pathlib import Path


from metasmith.models.lineage import (
    ProducedFile,
)
from metasmith.models.libraries import DataInstanceLibrary

from tests.metasmith.cache._cache_harness import capture_run
from tests.metasmith.cache.fixtures.cache_fixtures import (
    linear_3step,
    parallel_then_group,
)


def _run_workspace(virtual_runtime) -> Path:
    runs = sorted((virtual_runtime.home / "runs").glob("*"))
    assert runs, "no run_dir under virtual_runtime.home/runs/"
    return runs[-1]


def _load_results_lib(workspace: Path) -> DataInstanceLibrary:
    results = workspace / "results"
    assert results.exists(), f"no results dir at {results}"
    return DataInstanceLibrary.Load(results, attach_trace=True)


def test_telemetry_e2e_resume_yields_hits(tmp_path, virtual_runtime):
    task = linear_3step.build_task(tmp_path)
    capture_run(virtual_runtime, task)
    cold = _load_results_lib(_run_workspace(virtual_runtime))
    assert cold.find_failures() == []
    assert cold.summary()["counts"]["sessions"] == 1
    promoted = cold.find_invocations()
    capture_run(virtual_runtime, task)
    lib = _load_results_lib(_run_workspace(virtual_runtime))

    events = lib.find_invocations()
    assert events, "no InvocationEvents on rerun"
    statuses = {e.status for e in events}
    assert statuses == {"hit"}, (
        f"second run expected all hit, got {statuses!r}"
    )
    sids = {e.session_id for e in events}
    assert len(sids) == 1
    s = lib.summary()
    assert s["time"]["last_session"] == next(iter(sids))

    assert all(pf.path for e in promoted + events for pf in e.produces)
    assert all(
        pf.slot_id != pf.file_instance_id for e in events for pf in e.produces
    ), "cache-hit file ids must be minted from the path"
    assert all(e.step_name for e in promoted + events)
    promote_dtypes = {e.task_hash: {pf.dtype_key for pf in e.produces} for e in promoted}
    for e in events:
        assert {pf.dtype_key for pf in e.produces} == promote_dtypes[e.task_hash]


def test_telemetry_e2e_lineage_walk_parallel_then_group(tmp_path, virtual_runtime):
    task = parallel_then_group.build_task(tmp_path)
    capture_run(virtual_runtime, task)
    lib = _load_results_lib(_run_workspace(virtual_runtime))

    invocations = lib.find_invocations()
    assert invocations, "no InvocationEvents emitted"
    statuses = {e.status for e in invocations}
    assert statuses <= {"promoted", "hit", "miss"}, statuses
    assert len(invocations) >= 3, (
        f"expected ≥3 events for parallel_then_group, got {len(invocations)}"
    )
    promoted_or_miss = [e for e in invocations if e.status in ("promoted", "miss")]
    tx_keys = {e.transform_key for e in promoted_or_miss}
    assert tx_keys and "" not in tx_keys, (
        f"every promote-side event must carry transform_key, got {tx_keys!r}"
    )
    empty_consumes = [
        (e.task_hash[:8], e.transform_key)
        for e in promoted_or_miss if not e.consumes
    ]
    assert not empty_consumes, (
        f"promote-side events with empty consumes: {empty_consumes!r}"
    )

    for inv in invocations:
        for pf in inv.produces:
            descendants = list(lib.walk_ancestors(pf.file_instance_id))
            assert len(descendants) <= 64, "walk_ancestors should terminate"
            break
        break

    non_leaf = [e for e in invocations if e.consumes]
    assert non_leaf, "expected ≥1 non-leaf event in parallel_then_group"
    target = max(non_leaf, key=lambda e: sum(len(v) for v in e.consumes.values()))
    assert target.produces, f"event {target.task_hash[:8]} has no produces"
    descendants = list(lib.walk_ancestors(target.produces[0].file_instance_id))
    assert len(descendants) >= 1, (
        f"walk_ancestors from {target.task_hash[:8]} yielded 0 ancestors; "
        f"consumes encoding likely regressed"
    )

    promoted = [e for e in invocations if e.status == "promoted"]
    if promoted:
        path_bearing = [
            (pf.path, pf.slot_id, pf.file_instance_id)
            for e in promoted for pf in e.produces
            if pf.path and pf.file_instance_id != pf.slot_id
        ]
        assert path_bearing, (
            "no promoted event carries a populated ProducedFile.path "
            "with per-file file_instance_id; C0.5 emission regressed"
        )


def _stage_logs_for_shard(cache_root: Path, key_hex: str, body: str = "ok\n") -> Path:
    shard = cache_root / key_hex[:2] / key_hex[2:]
    logs_dir = shard / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    for name in (".command.sh", ".command.out", ".command.err", ".command.log"):
        (logs_dir / name).write_text(body)
    return logs_dir


def test_telemetry_e2e_get_logs_of_resolves_shard_and_flags_legacy(tmp_path, virtual_runtime):
    task = linear_3step.build_task(tmp_path)
    capture_run(virtual_runtime, task)
    workspace = _run_workspace(virtual_runtime)
    cache_root = virtual_runtime.home / "task_cache"
    assert cache_root.exists(), f"cache_root absent at {cache_root}"

    trace = workspace / "_metasmith" / "trace.jsonl"
    events = [
        json.loads(l)
        for l in trace.read_text().splitlines()
        if l.strip() and json.loads(l).get("event") != "session_start"
    ]
    assert events, "no events emitted to trace.jsonl"
    chosen = next((e for e in events if e.get("cache_key")), None)
    assert chosen is not None, "no event carries a cache_key"
    key_hex = chosen["cache_key"]
    logs_dir = _stage_logs_for_shard(cache_root, key_hex)

    lib = _load_results_lib(workspace)
    lib.set_cache_root(cache_root)

    produces = chosen.get("produces") or []
    assert produces, f"event {key_hex[:8]} has no produces"
    fid = produces[0]["file_instance_id"]

    bundle = lib.get_logs_of(fid)
    assert bundle.is_available()
    assert bundle.status == "available", (
        f"expected available logs, got {bundle.status!r}: {bundle.reason}"
    )
    assert bundle.stdout is not None and bundle.stdout.exists()
    assert bundle.stderr is not None and bundle.stderr.exists()
    assert bundle.command_sh is not None and bundle.command_sh.exists()
    assert bundle.command_log is not None and bundle.command_log.exists()

    shutil.rmtree(logs_dir)
    legacy = lib.get_logs_of(fid)
    assert legacy.status == "legacy_shard_no_logs" and not legacy.is_available()


def test_linear_3step_n_samples_yields_n_direct_parent_pairs(tmp_path, virtual_runtime):
    N = 3
    task = linear_3step.build_task(tmp_path, n_samples=N)
    capture_run(virtual_runtime, task)
    lib = _load_results_lib(_run_workspace(virtual_runtime))

    pairs = list(lib.Trace("cf::step_a", "cf::seed"))
    assert len(pairs) == N, (
        f"expected exactly {N} (step_a, seed) pairs for {N} samples, "
        f"got {len(pairs)} — likely cross-sample contamination "
        f"(N² aggregate or missing per-batch routing)"
    )
    seeds = {to_inst.path for _, to_inst in pairs}
    assert len(seeds) == N, (
        f"expected {N} distinct seeds, got {len(seeds)}: {seeds!r}"
    )

    events = lib.find_invocations()
    step1_events = [
        e for e in events
        if e.step_order == 1 and e.status in ("promoted", "miss")
    ]
    assert len(step1_events) == N, "emission is one event per batch, not per step"
    step1_consumes = {
        tuple(sorted((k, tuple(sorted(v))) for k, v in e.consumes.items()))
        for e in step1_events
    }
    assert len(step1_consumes) == N, "batches share consumes (aggregation)"
    produced = {pf.file_instance_id for e in events for pf in e.produces}
    consumed_later = {
        iid for e in events if e.step_order > 1
        for ids in e.consumes.values() for iid in ids
    }
    assert consumed_later and consumed_later <= produced
