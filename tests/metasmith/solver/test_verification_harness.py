from __future__ import annotations

import inspect
import io
import token
import tokenize


from metasmith.models.solver import Application, Endpoint, Transform
from metasmith.testing import solver_verification as sv
from metasmith.testing.solver_verification import (
    GeneratorDials,
    SolverProblem,
    check_plan,
    generate_problem,
    plan_fingerprint,
)


def _micro_plan(*, anchor_props: set[str]):
    given_tr = Transform()
    d_root = given_tr.AddProduct(properties={"root"})
    d_side = given_tr.AddProduct(properties={"side"})
    e_root = Endpoint(properties={"root"})
    e_side = Endpoint(properties={"side"})
    given = Application(
        initial_timeline=0,
        transform=given_tr,
        used={},
        produced=[{d_root: e_root, d_side: e_side}],
    )

    maker = Transform()
    m_in = maker.AddRequirement(properties={"root"})
    m_out = maker.AddProduct(properties={"leaf"})
    e_leaf = Endpoint(properties={"leaf"})
    make = Application(
        initial_timeline=0,
        transform=maker,
        used={m_in: e_root},
        produced=[{m_out: e_leaf}],
    )

    target = Transform()
    anchor = target.AddRequirement(properties=set(anchor_props))
    leaf_dep = target.AddRequirement(properties={"leaf"}, parents={anchor})
    anchor_ep = e_root if "root" in anchor_props else e_side
    tail = Application(
        initial_timeline=0,
        transform=target,
        used={anchor: anchor_ep, leaf_dep: e_leaf},
        produced=[{}],
    )

    problem = SolverProblem(
        given=[{e_root, e_side}], transforms=[maker], target=target, name="micro"
    )
    return problem, [given, make, tail]


class _FakeSolution:
    def __init__(self, steps):
        self.dependency_plan = list(steps)


class TestFingerprint:
    def test_the_harness_never_reads_instance_id(self):
        source = inspect.getsource(sv)
        names = {
            tok.string
            for tok in tokenize.generate_tokens(io.StringIO(source).readline)
            if tok.type == token.NAME
        }
        assert "instance_id" not in names

    def test_ignores_step_order(self):
        solution = generate_problem(
            12, GeneratorDials(n_types=6, n_extra_transforms=4)
        ).solve()
        forward = plan_fingerprint(solution)
        backward = plan_fingerprint(list(reversed(solution.dependency_plan)))
        assert forward == backward

    def test_separates_a_swapped_binding(self):
        tr = Transform()
        slot_a = tr.AddRequirement(properties={"a"})
        slot_b = tr.AddRequirement(properties={"b"})
        tr.AddProduct(properties={"out"})
        left = Endpoint(properties={"a", "b", "left"})
        right = Endpoint(properties={"a", "b", "right"})

        straight = Application(0, tr, {slot_a: left, slot_b: right}, [{}])
        swapped = Application(0, tr, {slot_a: right, slot_b: left}, [{}])
        assert plan_fingerprint([straight]) != plan_fingerprint([swapped])


class TestChecker:
    def test_accepts_a_sound_plan(self):
        problem, steps = _micro_plan(anchor_props={"root"})
        verdict = check_plan(problem, _FakeSolution(steps))
        assert verdict.ok, verdict.violations

    def test_refuses_a_lineage_constraint_that_is_not_an_ancestor(self):
        problem, steps = _micro_plan(anchor_props={"side"})
        verdict = check_plan(problem, _FakeSolution(steps))
        assert not verdict.ok
        assert any("descended from" in v for v in verdict.violations), verdict.violations

    def test_refuses_an_input_no_step_produces(self):
        problem, steps = _micro_plan(anchor_props={"root"})
        tail = steps[-1]
        dep = next(d for d in tail.used if "leaf" in d.properties)
        tail.used[dep] = Endpoint(properties={"leaf", "smuggled"})
        verdict = check_plan(problem, _FakeSolution(steps))
        assert not verdict.ok
        assert any("no step produces" in v for v in verdict.violations), verdict.violations

    def test_refuses_a_binding_that_does_not_satisfy_its_slot(self):
        problem, steps = _micro_plan(anchor_props={"root"})
        make = steps[1]
        dep = next(iter(make.used))
        make.used[dep] = Endpoint(properties={"unrelated"})
        verdict = check_plan(problem, _FakeSolution(steps))
        assert not verdict.ok
        assert any("slot requiring" in v for v in verdict.violations), verdict.violations

    def test_refuses_a_cycle_between_two_steps(self):
        up = Transform()
        up_in = up.AddRequirement(properties={"b"})
        up_out = up.AddProduct(properties={"a"})
        down = Transform()
        down_in = down.AddRequirement(properties={"a"})
        down_out = down.AddProduct(properties={"b"})
        ea = Endpoint(properties={"a"})
        eb = Endpoint(properties={"b"})
        target = Transform()
        t_in = target.AddRequirement(properties={"a"})

        steps = [
            Application(0, up, {up_in: eb}, [{up_out: ea}]),
            Application(0, down, {down_in: ea}, [{down_out: eb}]),
            Application(0, target, {t_in: ea}, [{}]),
        ]
        problem = SolverProblem(given=[set()], transforms=[up, down], target=target)
        verdict = check_plan(problem, _FakeSolution(steps))
        assert not verdict.ok
        assert any("cycle" in v for v in verdict.violations), verdict.violations

    def test_refuses_a_plan_that_never_reaches_the_target(self):
        problem, steps = _micro_plan(anchor_props={"root"})
        verdict = check_plan(problem, _FakeSolution(steps[:-1]))
        assert not verdict.ok
        assert any("target transform" in v for v in verdict.violations), verdict.violations
        assert not check_plan(problem, _FakeSolution([])).ok

    def test_refuses_a_step_that_consumes_a_later_step_s_output(self):
        problem, steps = _micro_plan(anchor_props={"root"})
        shuffled = [steps[0], steps[2], steps[1]]
        verdict = check_plan(problem, _FakeSolution(shuffled))
        assert not verdict.ok
        assert any("later step" in v for v in verdict.violations), verdict.violations


_DIAL_MATRIX: list[tuple[str, int, GeneratorDials]] = [
    ("plain", 21, GeneratorDials(n_types=6, n_extra_transforms=3)),
    ("cyclic", 22, GeneratorDials(n_types=7, n_extra_transforms=5, cycle_density=0.8)),
    (
        "lineage",
        23,
        GeneratorDials(
            n_types=7, n_extra_transforms=5, lineage_density=0.9, target_lineage=1.0
        ),
    ),
    (
        "duplicates",
        24,
        GeneratorDials(n_types=7, n_extra_transforms=3, n_duplicate_transforms=5),
    ),
    (
        "product-groups",
        25,
        GeneratorDials(n_types=7, n_extra_transforms=4, product_group_density=0.9),
    ),
    (
        "multi-given",
        26,
        GeneratorDials(n_types=7, n_given=2, n_given_groups=3, n_extra_transforms=4),
    ),
]
