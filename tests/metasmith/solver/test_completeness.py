from __future__ import annotations

from metasmith.testing.solver_verification import (
    GeneratorDials,
    check_plan,
    generate_problem,
)


def test_a_multi_sample_solve_is_not_reported_as_a_failure():
    for seed in range(8):
        problem = generate_problem(
            seed,
            GeneratorDials(n_types=7, n_given=2, n_given_groups=3, n_extra_transforms=4),
        )
        solution = problem.solve()
        verdict = check_plan(problem, solution)
        assert verdict.ok, verdict.violations
        assert solution.complete, (
            "a sound, target-reaching, multi-sample plan reported as incomplete"
        )
