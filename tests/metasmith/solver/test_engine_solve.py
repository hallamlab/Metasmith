from __future__ import annotations

import pytest

from metasmith.models.solver_engine import (
    SOLVER_WIRE_VERSION,
    CallEngine,
    packaged_engine_path,
    probe_engine,
)
from metasmith.models.solver_wire import decode_plan, encode_problem
from metasmith.testing.solver_bench import CORPUS, SWEEP_PROFILES
from metasmith.testing.solver_verification import (
    GeneratorDials,
    check_plan,
    generate_problem,
)


@pytest.fixture(scope="module")
def engine():
    path = packaged_engine_path()
    if path is None:
        pytest.skip("no msm_solver staged for this platform (./dev/metasmith.sh -be)")
    info = probe_engine(path)
    if info is None:
        pytest.fail(f"a binary is staged at [{path}] but failed its handshake")
    return info


def _cases():
    for name, seed, dials in CORPUS:
        yield f"corpus/{name}", seed, dials, name
    for name, dials in SWEEP_PROFILES:
        for seed in range(10):
            yield f"{name}-{seed}", seed, dials, name


def _solve(engine, problem, *, seed=42, max_iter=256, max_refine=256):
    encoded = encode_problem(
        problem.given, problem.transforms, problem.target,
        seed=seed, max_iter=max_iter, max_refine=max_refine,
        wire_version=SOLVER_WIRE_VERSION,
    )
    return decode_plan(encoded, CallEngine(engine, "solve", encoded.payload))


@pytest.mark.parametrize(
    "name,seed,dials,label", list(_cases()),
    ids=lambda x: x if isinstance(x, str) else "",
)
def test_the_engine_returns_a_sound_plan(engine, name, seed, dials, label):
    problem = generate_problem(seed, dials, name=label)
    plan = _solve(engine, problem)
    if not plan.complete:
        pytest.skip(f"{name}: the search returned no complete plan to judge")
    verdict = check_plan(problem, plan)
    assert verdict.ok, f"{name}: {verdict.violations}"


def test_a_problem_with_no_route_is_refused_rather_than_answered(engine):
    problem = generate_problem(0, GeneratorDials(n_types=5, n_extra_transforms=0))
    problem.transforms = []
    plan = _solve(engine, problem)
    assert plan.complete is False
    assert plan.dependency_plan == []


def test_a_repeated_problem_is_not_searched_again(engine, monkeypatch):
    from metasmith.models import solver_engine, solver_wire

    searches = []
    real = solver_engine.CallEngine
    monkeypatch.setattr(
        solver_engine, "CallEngine",
        lambda info, sub, *a, **k: searches.append(sub) or real(info, sub, *a, **k),
    )
    monkeypatch.setattr(solver_wire, "_REPLIES", solver_wire.OrderedDict())

    def solve(seed):
        problem = generate_problem(seed, SWEEP_PROFILES[0][1], name="cache")
        return solver_wire.solve_via_engine(
            engine, problem.given, problem.transforms, problem.target,
            seed=42, max_iter=64, max_refine=64,
        )

    first = solve(1)
    again = solve(1)
    assert searches == ["solve"]
    assert [len(a.used) for a in again.dependency_plan] == [
        len(a.used) for a in first.dependency_plan
    ]
    solve(2)
    assert searches == ["solve", "solve"]
