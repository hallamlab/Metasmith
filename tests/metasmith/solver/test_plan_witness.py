"""The engine's own verdict on the plans it returns, and on plans built to be wrong.

`solver_witness` is the trusted computing base -- the crate the Lean proof is
about -- so this suite adjudicates the engine's answer rather than comparing it
to a second solver's.

`solver_spec.check_spec` appears here as an independent second opinion written in
another language from the same specification. Its *disagreements* with the engine
are the interesting output: they are the only thing that can catch a clause the
port states differently from the reference. It is never the thing under test, and
it must not be edited to agree.

The decoys carry most of the value, and they are shared with `test_plan_spec` so
both sides adjudicate the same mutated plans. A clause with no decoy has never
been shown to reject anything.
"""

from __future__ import annotations

import pytest

from metasmith.models.solver_backend import Backend
from metasmith.models.solver_engine import EngineFor
from metasmith.testing.solver_bench import CORPUS, STRESS_CORPUS
from metasmith.testing.solver_spec import check_spec
from metasmith.testing.witness_check import (
    DECOYS,
    apply_decoy,
    solve_and_check,
    witness_check,
)

# Skipping rather than failing when nothing is staged: a witness that is not
# there cannot be wrong. Passing silently on the *python* solver is the failure
# mode worth guarding, and the backend assertion inside each test does that.
_staged = EngineFor("check") is not None
needs_engine = pytest.mark.skipif(
    not _staged, reason="no staged msm_solver advertising the 'check' capability"
)

ALL_CASES = [(f"{n}", s, d) for n, s, d in CORPUS + STRESS_CORPUS]


@needs_engine
@pytest.mark.parametrize("name,seed,dials", ALL_CASES, ids=[c[0] for c in ALL_CASES])
def test_the_two_statements_of_the_specification_agree(name, seed, dials):
    """The rust witness and the python reference, on the plan and on every decoy.

    Both are written from `docs/metasmith/solver-spec.md`, in different languages,
    by different code paths. Agreement on an accepted plan is weak evidence;
    agreement on ten deliberately broken ones is what makes a divergence between
    the two visible at all.
    """
    assert Backend("solve") == "rust"
    from metasmith.testing.solver_verification import generate_problem

    request, reply, engine = solve_and_check(generate_problem(seed, dials, name=name))
    if not engine.complete:
        pytest.skip("incomplete plan; soundness is not the question")
    reference = check_spec(request, reply)
    assert engine.ok == reference.ok, (
        f"{name}: engine says ok={engine.ok} on {engine.clauses}, "
        f"reference says ok={reference.ok} on {reference.violations}"
    )
    if not engine.ok:
        return
    for clause in sorted(DECOYS):
        bad = apply_decoy(clause, request, reply)
        if bad is None:
            continue
        got_engine = witness_check(*bad)
        got_reference = check_spec(*bad)
        assert got_engine.ok == got_reference.ok, (
            f"{name}/{clause}: engine {got_engine.clauses} vs "
            f"reference {got_reference.violations}"
        )
        assert got_engine.violated(clause) == got_reference.violated(clause), (
            f"{name}/{clause}: the two disagree about which clause fired -- "
            f"engine {got_engine.clauses} vs reference {got_reference.violations}"
        )
