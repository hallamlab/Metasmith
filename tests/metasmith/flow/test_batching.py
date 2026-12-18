from __future__ import annotations



from .conftest import (
    assert_arity_via_oracle,
    build_batched_plan,
    run_and_load,
)


def _bootstrap_events(events: list[dict]) -> list[dict]:
    return [e for e in events if e.get("type") == "bootstrap_call"]


def _expected_batches(n_inputs: int, batch_size: int) -> list[tuple[int, int]]:
    return [
        (i, min(i + batch_size, n_inputs))
        for i in range(0, n_inputs, batch_size)
    ]


def _invocation_consumes_sets(lib) -> list[set[str]]:
    out: list[set[str]] = []
    for event in lib.find_invocations(status="promoted"):
        merged: set[str] = set()
        for parents in event.consumes.values():
            merged.update(parents)
        out.append(merged)
    return out


def test_g3_uneven_batches(tmp_path, virtual_runtime):
    n, bs = 3, 2
    bp = build_batched_plan(tmp_path, n_inputs=n, batch_size=bs)
    task, lib = run_and_load(virtual_runtime, bp)
    events = virtual_runtime.parse_trace()

    assert_arity_via_oracle(events, task)
    bootstraps = _bootstrap_events(events)
    expected_slices = _expected_batches(n, bs)
    assert len(bootstraps) == len(expected_slices), (
        f"<G3> expected {len(expected_slices)} bootstrap_calls "
        f"for n={n} bs={bs}, got {len(bootstraps)}"
    )
    got_slices = [(e["batch_start"], e["batch_end"]) for e in bootstraps]
    assert got_slices == expected_slices, (
        f"<G3> slice mismatch: expected {expected_slices}, got {got_slices}"
    )

    consume_sets = _invocation_consumes_sets(lib)
    assert len(consume_sets) == n, (
        f"<G3> expected {n} promoted events (one per member), got {len(consume_sets)}"
    )
    assert all(len(c) == 1 for c in consume_sets), (
        f"<G3> a member's consumes must be its own input alone: {consume_sets}"
    )
    assert len(set.union(*consume_sets)) == n, (
        f"<G3> the members do not cover {n} distinct inputs: {consume_sets}"
    )
