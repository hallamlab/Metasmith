from __future__ import annotations

import pytest

from metasmith.models.solver_backend import Backend
from metasmith.models.solver_engine import SOLVER_WIRE_VERSION, CallEngine, EngineFor
from metasmith.models.solver_wire import encode_problem
from metasmith.testing.solver_bench import CORPUS, STRESS_CORPUS
from metasmith.testing.solver_spec import check_spec
from metasmith.testing.witness_check import DECOYS, apply_decoy
from metasmith.testing.solver_verification import generate_problem

ALL_CASES = [(n, s, d) for n, s, d in CORPUS + STRESS_CORPUS]


@pytest.fixture(scope="module")
def engine():
    info = EngineFor("solve")
    if info is None:
        pytest.skip("no msm_solver advertising `solve` (src/workflow_solver/dev.sh -b1)")
    return info


def _wire(engine, problem, max_iter=256):
    encoded = encode_problem(
        [set(g) for g in problem.given],
        list(problem.transforms),
        problem.target,
        seed=42, max_iter=max_iter, max_refine=256, wire_version=SOLVER_WIRE_VERSION,
    )
    return encoded.payload, CallEngine(engine, "solve", encoded.payload)


# --------------------------------------------------------------------------
# decoys
# --------------------------------------------------------------------------
#
# The mutations live in `witness_check` so that this suite and the engine's own
# witness adjudicate the SAME mutated plans. A decoy that differs between the two
# turns a real disagreement into a diff nobody can read.


@pytest.mark.parametrize("clause", sorted(DECOYS))
def test_each_clause_rejects_a_plan_built_to_break_it(engine, clause):
    """A decoy caught by the wrong clause proves nothing about this one."""
    hosted = 0
    for name, seed, dials in ALL_CASES:
        request, reply = _wire(engine, generate_problem(seed, dials, name=name))
        if not (reply["complete"] and check_spec(request, reply).ok):
            continue
        # Derived from a reply the checker has just accepted, so a rejection
        # cannot be blamed on the plan merely being malformed.
        bad = apply_decoy(clause, request, reply)
        if bad is None:
            continue
        hosted += 1
        got = check_spec(*bad)
        assert got.violated(clause), (
            f"{clause} decoy on {name} was not caught by {clause}; "
            f"got {got.violations or 'nothing at all'}"
        )
    assert hosted, f"no corpus case can host a {clause} decoy, so it is untested"
