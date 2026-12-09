from __future__ import annotations

from pathlib import Path

import pytest

from metasmith.agents import Agent, Plan, Spec, TargetBuilder
from metasmith.env import Runtime
from metasmith.models.direct_run import RunTransform
from metasmith.models.remote import Source
from metasmith.models.solver import Endpoint, Transform
from metasmith.models.variadic import SetCandidates, SetTypes, VariadicError
from metasmith.models.workflow import WorkflowPlan
from metasmith.testing import mock_transforms as mt

from .conftest import (
    _MOCK_TYPE_PROPERTIES, BuiltPlan, _build_samples_lib, _build_transform_lib, _build_type_lib, run_and_load,
)

BINNERS = ["metabat2", "maxbin2", "concoct"]


def _library(tmp_path: Path, binners=BINNERS, default: list[str] | None = None):
    # `mock::bins` is the supertype every `mock::<binner>_bins` is a; `report` reads the aggregate.
    types_path = _build_type_lib(tmp_path / "types.yml", [*_MOCK_TYPE_PROPERTIES, "bins"])
    samples = _build_samples_lib(tmp_path, types_path, n_samples=1, dtype="assembly")
    transforms = mt.variadic_aggregator(
        "das", {"members": "mock::bins"}, "mock::merged", "mock::assembly",
        default={"members": [f"mock::{b}_bins" for b in default or []]},
    )
    transforms |= mt.step_transform("report", {"m": ("mock::merged", [])}, "mock::annotated", "m")
    for b in binners:
        transforms |= mt.step_transform(b, {"asm": ("mock::assembly", [])}, f"mock::{b}_bins", "asm")
    return samples, _build_transform_lib(tmp_path / "tr", types_path, transforms)


def _plan(samples, tr_lib, targets):
    return Plan([Spec(input_library=samples, target_types=targets, sample_type="mock::assembly")], transform_libraries=[tr_lib])


def _das_reads(task) -> list[list[str]]:
    return sorted(
        sorted(u.dtype_name.split("::")[1].removesuffix("_bins") for u in s.uses if u.dtype_name.endswith("_bins"))
        for s in task.plan.steps if s.transform.name == "das"
    )


def _targets(*sets):
    # A set of None is a target that names no set.
    tb = TargetBuilder()
    for s in sets:
        tb.Add("mock::merged", parents=[] if s is None else [tb.Set("mock::bins", members=[f"mock::{b}_bins" for b in s])])
    return tb


@pytest.mark.parametrize("sets, reads", [
    pytest.param([["metabat2", "maxbin2"]], [["maxbin2", "metabat2"]], id="exact-membership"),
    pytest.param([["concoct"]], [["concoct"]], id="one-member"),
    pytest.param([["metabat2", "maxbin2"], BINNERS], [["concoct", "maxbin2", "metabat2"], ["maxbin2", "metabat2"]], id="two-sets-two-steps"),
])
def test_the_aggregator_reads_exactly_its_set(tmp_path, sets, reads):
    task = _plan(*_library(tmp_path), _targets(*sets))
    assert task.ok, task.plan.dropped_targets
    assert _das_reads(task) == reads


def test_a_lineage_pin_beside_the_set_stays_a_pin(tmp_path):
    tb = TargetBuilder()
    published = tb.Add("mock::metabat2_bins")
    tb.Add("mock::merged", parents=[published, tb.Set("mock::bins", members=["mock::metabat2_bins", "mock::maxbin2_bins"])])
    task = _plan(*_library(tmp_path), tb)
    assert task.ok, task.plan.dropped_targets
    assert _das_reads(task) == [["maxbin2", "metabat2"]]
    assert sum(s.transform.name == "metabat2" for s in task.plan.steps) == 1


def test_a_member_nobody_makes_drops_the_target(tmp_path):
    task = _plan(*_library(tmp_path, binners=["metabat2"]), _targets(["metabat2", "maxbin2"]))
    assert not task.ok
    assert _das_reads(task) == []


def test_an_aggregate_with_no_set_is_refused(tmp_path):
    with pytest.raises(VariadicError, match="name its members as a set"):
        _plan(*_library(tmp_path), ["mock::merged"])


DEFAULT = ["maxbin2", "metabat2"]


@pytest.mark.parametrize("sets, reads", [
    pytest.param([None], [DEFAULT], id="no-set-reads-the-default"),
    pytest.param([["concoct"]], [["concoct"]], id="a-named-set-overrides-it"),
    pytest.param([None, DEFAULT], [DEFAULT], id="naming-the-default-is-one-step"),
])
def test_a_default_fills_the_set_no_target_names(tmp_path, sets, reads):
    task = _plan(*_library(tmp_path, default=DEFAULT), _targets(*sets))
    assert task.ok, task.plan.dropped_targets
    assert _das_reads(task) == reads


def test_a_named_set_withholds_the_default_from_its_case(tmp_path):
    # Only the default reads metabat2, so a consumer pinned under it could be fed by nothing else.
    tb = TargetBuilder()
    tb.Add("mock::merged", parents=[tb.Set("mock::bins", members=["mock::concoct_bins"])])
    tb.Add("mock::annotated", parents=[tb.Add("mock::metabat2_bins")])
    task = _plan(*_library(tmp_path, default=DEFAULT), tb)
    assert not task.ok
    assert DEFAULT not in _das_reads(task)


def test_a_defaulted_aggregate_runs_as_an_intermediate(tmp_path, virtual_runtime):
    task = _plan(*_library(tmp_path, default=DEFAULT), ["mock::annotated"])
    assert task.ok, task.plan.dropped_targets
    assert _das_reads(task) == [DEFAULT]
    restored = WorkflowPlan.Unpack(task.plan.Pack(), _libraries(task))
    assert _shape(restored) == _shape(task.plan)
    _, results = run_and_load(virtual_runtime, BuiltPlan(task.plan, task.data_libraries[0], list(task.transform_libraries)))
    assert "mock::annotated" in set(results.manifest.values())


def test_a_default_member_of_another_type_is_refused_at_load():
    with pytest.raises(AssertionError, match=r"default members \[\['bam'\]\] are not a \['bins'\]"):
        Transform().AddRequirement(Endpoint({"bins"}), variadic=True, default=[Endpoint({"bam"})])


@pytest.mark.parametrize("set_type, members, match", [
    pytest.param("mock::bins", ["mock::metabat2_bins", "mock::bam"], r"\['mock::bam'\] are not a \[mock::bins\]", id="member-not-a-set-type"),
    pytest.param("mock::bam", ["mock::bam"], r"no variadic transform that makes it takes a set of \[mock::bam\]", id="set-type-not-taken"),
])
def test_a_set_the_target_cannot_take_is_refused_before_the_solve(tmp_path, set_type, members, match):
    tb = TargetBuilder()
    tb.Add("mock::merged", parents=[tb.Set(set_type, members=members)])
    with pytest.raises(VariadicError, match=match):
        _plan(*_library(tmp_path), tb)


def test_set_options_are_property_checks_on_the_library(tmp_path):
    # The mock types extend nothing: a binner's table is a `mock::bins` by its properties alone.
    _, tr_lib = _library(tmp_path, binners=["metabat2", "maxbin2"])
    types = {f"mock::{n}": tr_lib.GetType(f"mock::{n}") for n in ["bins", "bam", "merged", "assembly", *(f"{b}_bins" for b in BINNERS)]}
    models = [tr.model for _, tr in tr_lib.IterateTransforms()]
    assert SetTypes(types["mock::merged"], types, models) == ["mock::bins", "mock::concoct_bins", "mock::maxbin2_bins", "mock::metabat2_bins"]  # broadest first
    assert SetTypes(types["mock::bam"], types, models) == []
    # concoct is a `mock::bins` but nothing here makes it; `mock::bins` itself would stand for any member
    assert SetCandidates(types["mock::bins"], types, models) == ["mock::maxbin2_bins", "mock::metabat2_bins"]


def test_each_case_solves_with_its_own_set(tmp_path):
    samples, tr_lib = _library(tmp_path)
    task = Plan([
        Spec(input_library=samples, name="pair", target_types=_targets(["metabat2", "maxbin2"]), sample_type="mock::assembly"),
        Spec(input_library=samples, name="all", target_types=_targets(BINNERS), sample_type="mock::assembly"),
    ], transform_libraries=[tr_lib])
    assert task.ok, task.plan.dropped_targets
    by_case = {tuple(s.cases): sorted(u.dtype_name for u in s.uses if u.dtype_name.endswith("_bins"))
               for s in task.plan.steps if s.transform.name == "das"}
    assert by_case == {
        ("pair",): ["mock::maxbin2_bins", "mock::metabat2_bins"],
        ("all",): ["mock::concoct_bins", "mock::maxbin2_bins", "mock::metabat2_bins"],
    }


def _libraries(task) -> dict:
    return {lib.GetKey(): lib for lib in [*task.transform_libraries, *task.data_libraries]}


def _shape(plan) -> list:
    return [(s.transform.GetKey(), sorted(d.key for d in s.dependency_map), [u.instance_id for u in s.uses]) for s in plan.steps]


def test_a_saved_plan_reloads_each_specialized_step(tmp_path):
    task = _plan(*_library(tmp_path), _targets(["metabat2", "maxbin2"], BINNERS))
    restored = WorkflowPlan.Unpack(task.plan.Pack(), _libraries(task))
    assert _shape(restored) == _shape(task.plan)
    assert _das_reads(type(task)(ok=True, plan=restored, data_libraries=[], transform_libraries=[])) == _das_reads(task)


@pytest.mark.parametrize("corrupt, match", [
    pytest.param(lambda s: s.update(schema="v9"), "schema", id="unknown-schema"),
    pytest.param(lambda s: s["dependency_map"].update(nope=[]), "does not declare", id="unknown-dependency"),
])
def test_a_step_this_version_cannot_read_is_refused(tmp_path, corrupt, match):
    task = _plan(*_library(tmp_path), _targets(["metabat2", "maxbin2"]))
    packed = task.plan.Pack()
    (das,) = [s for s in packed["steps"] if s.get("members")]
    corrupt(das)
    with pytest.raises(ValueError, match=match):
        WorkflowPlan.Unpack(packed, _libraries(task))


def test_a_compiled_plan_runs_the_specialized_step(tmp_path, virtual_runtime):
    task = _plan(*_library(tmp_path), _targets(["metabat2", "maxbin2"]))
    _, results = run_and_load(virtual_runtime, BuiltPlan(task.plan, task.data_libraries[0], list(task.transform_libraries)))
    assert "mock::merged" in set(results.manifest.values())


@pytest.fixture
def agent_home(tmp_path) -> Path:
    home = tmp_path / "msm_home"
    (home / "lib").mkdir(parents=True)
    Agent(home=Source.FromLocal(home), runtime=Runtime.DOCKER).Save(home / "lib" / "agent.yml")
    return home


def test_a_direct_run_reads_each_member_given(tmp_path, agent_home):
    samples, tr_lib = _library(tmp_path)
    (asm,) = [p for p, t in samples.manifest.items() if t == "mock::assembly"]
    for b in ["metabat2", "maxbin2"]:
        (samples.location / f"{b}.tsv").write_text("c1\tb1\n", encoding="utf-8")
        samples.AddItem(Path(f"{b}.tsv"), f"mock::{b}_bins")
    samples.Save()
    work = tmp_path / "work"
    result = RunTransform(
        transform=tr_lib.location / "das.py", data_library=samples, work_dir=work, agent_home=agent_home,
        inputs=[("anchor", asm), ("members", Path("metabat2.tsv")), ("members", Path("maxbin2.tsv"))],
    )
    assert result.success
    (out,) = [p for p in work.iterdir() if not p.name.startswith((".", "_"))]
    assert out.read_text().split() == ["mock::maxbin2_bins", "mock::metabat2_bins"]


QC = ["checkm", "gunc"]


def _two_set_library(tmp_path: Path, join_default: dict[str, list[str]] | None = None):
    # `join` takes a set of bins and a set of qc reports; `das` beside it makes the same type from bins alone.
    qc_types = {"qc": {"qc"}, **{f"{q}_qc": {"qc", f"method:{q}"} for q in QC}}
    types_path = _build_type_lib(tmp_path / "types.yml", [*_MOCK_TYPE_PROPERTIES, "bins"], extra=qc_types)
    samples = _build_samples_lib(tmp_path, types_path, n_samples=1, dtype="assembly")
    transforms = mt.variadic_aggregator("das", {"members": "mock::bins"}, "mock::merged", "mock::assembly")
    transforms |= mt.variadic_aggregator("join", {"bins": "mock::bins", "qcs": "mock::qc"}, "mock::merged", "mock::assembly", default=join_default)
    for b in BINNERS:
        transforms |= mt.step_transform(b, {"asm": ("mock::assembly", [])}, f"mock::{b}_bins", "asm")
    for q in QC:
        transforms |= mt.step_transform(q, {"asm": ("mock::assembly", [])}, f"mock::{q}_qc", "asm")
    return samples, _build_transform_lib(tmp_path / "tr", types_path, transforms)


def _set_targets(*sets_per_target):
    tb = TargetBuilder()
    for sets in sets_per_target:
        tb.Add("mock::merged", parents=[tb.Set(f"mock::{family}", members=[f"mock::{m}_{family}" for m in ms]) for family, ms in sets])
    return tb


def _reads(task) -> list[tuple[str, list[str]]]:
    return sorted(
        (s.transform.name, sorted(u.dtype_name.removeprefix("mock::") for u in s.uses if u.dtype_name.endswith(("_bins", "_qc"))))
        for s in task.plan.steps if s.transform.name in {"das", "join"}
    )


def test_a_contract_takes_one_set_per_variadic_input(tmp_path, virtual_runtime):
    targets = _set_targets([("bins", ["metabat2", "maxbin2"]), ("qc", ["checkm"])], [("bins", ["metabat2", "maxbin2"])])
    task = _plan(*_two_set_library(tmp_path), targets)
    assert task.ok, task.plan.dropped_targets
    # Each target gets its own step: the two-set product is not a product of the bins alone.
    assert _reads(task) == [
        ("das", ["maxbin2_bins", "metabat2_bins"]),
        ("join", ["checkm_qc", "maxbin2_bins", "metabat2_bins"]),
    ]
    packed = {s["transform"].rsplit("::", 1)[1]: s for s in task.plan.Pack()["steps"] if s.get("token")}
    assert (packed["das.py"]["schema"], packed["join.py"]["schema"]) == ("v3", "v4")
    assert packed["join.py"]["sets"] == [[["bins", "method:maxbin2"], ["bins", "method:metabat2"]], [["method:checkm", "qc"]]]
    restored = WorkflowPlan.Unpack(task.plan.Pack(), _libraries(task))
    assert _shape(restored) == _shape(task.plan)
    _, results = run_and_load(virtual_runtime, BuiltPlan(task.plan, task.data_libraries[0], list(task.transform_libraries)))
    assert list(results.manifest.values()).count("mock::merged") == 2


def test_a_set_no_contract_takes_with_its_siblings_is_refused_before_the_solve(tmp_path):
    with pytest.raises(VariadicError, match=r"no variadic transform that makes it takes a set of \[mock::qc\]"):
        _plan(*_two_set_library(tmp_path), _set_targets([("qc", ["checkm"])]))


def test_a_set_named_for_one_input_takes_the_default_for_the_other(tmp_path):
    task = _plan(*_two_set_library(tmp_path, {"bins": ["mock::metabat2_bins"]}), _set_targets([("qc", ["checkm"])]))
    assert task.ok, task.plan.dropped_targets
    assert _reads(task) == [("join", ["checkm_qc", "metabat2_bins"])]


def test_a_direct_run_reads_each_variadic_input_given(tmp_path, agent_home):
    samples, tr_lib = _two_set_library(tmp_path)
    (asm,) = [p for p, t in samples.manifest.items() if t == "mock::assembly"]
    for name, dtype in [("metabat2", "mock::metabat2_bins"), ("checkm", "mock::checkm_qc"), ("gunc", "mock::gunc_qc")]:
        (samples.location / f"{name}.tsv").write_text("x\n", encoding="utf-8")
        samples.AddItem(Path(f"{name}.tsv"), dtype)
    samples.Save()
    work = tmp_path / "work"
    result = RunTransform(
        transform=tr_lib.location / "join.py", data_library=samples, work_dir=work, agent_home=agent_home,
        inputs=[("anchor", asm), ("qcs", Path("gunc.tsv")), ("bins", Path("metabat2.tsv")), ("qcs", Path("checkm.tsv"))],
    )
    assert result.success
    (out,) = [p for p in work.iterdir() if not p.name.startswith((".", "_"))]
    assert out.read_text().split() == ["mock::metabat2_bins", "mock::checkm_qc", "mock::gunc_qc"]
