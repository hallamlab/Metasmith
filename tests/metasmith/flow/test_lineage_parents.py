from __future__ import annotations

from metasmith.models.workflow import Case
from pathlib import Path


from metasmith.models.libraries import (
    DataInstanceLibrary,
)
from metasmith.models.workflow import WorkflowPlan
from metasmith.testing import mock_transforms as mt

from tests.metasmith.flow.conftest import (
    _MOCK_TYPE_PROPERTIES,
    _build_transform_lib,
    _build_type_lib,
    _make_target_model,
)
from metasmith.testing.pool_fixtures import pool_backed


def _build_binner_plan(
    tmp_path: Path,
    *,
    target_bin_types: list[str],
):
    types_path = _build_type_lib(tmp_path / "types.yml")
    lib = DataInstanceLibrary(tmp_path / "samples.xgdb")
    lib.AddTypeLibrary(types_path, namespace="mock")
    sdir = lib.location / "sample_00"
    sdir.mkdir(parents=True, exist_ok=True)
    (sdir / "assembly.fa").write_text(">a\nACGT\n", encoding="utf-8")
    (sdir / "aln.bam").write_text("mock bam", encoding="utf-8")
    asm = lib.AddItem(Path("sample_00/assembly.fa"), "mock::assembly")
    lib.AddItem(Path("sample_00/aln.bam"), "mock::bam", parents=[asm])
    pool_backed(lib)
    lib.Save()

    tr_lib = _build_transform_lib(
        tmp_path / "tr", types_path, mt.binner_transforms()
    )

    target_model = _make_target_model([_MOCK_TYPE_PROPERTIES[t] for t in target_bin_types])
    given = [[sv] for sv in lib.AsSamples("mock::assembly")]
    plan = WorkflowPlan.Generate(
        cases=Case.ByShape(given, target=target_model, target_names=list(target_bin_types)),
        transforms=[tr_lib],
    )
    return lib, tr_lib, plan


def _instance_ids_for_dtype(plan: WorkflowPlan, dtype_substr: str) -> list[str]:
    ids: list[str] = []
    for step in plan.steps:
        for group in step.produces:
            for inst in group:
                if dtype_substr in (inst.dtype_name or ""):
                    ids.append(inst.instance_id)
    return ids


def test_lp2_distinct_parents_distinct_ids(tmp_path):
    _lib, _tr, plan = _build_binner_plan(
        tmp_path, target_bin_types=["metabat2_bins", "maxbin2_bins"]
    )
    assert isinstance(plan, WorkflowPlan), f"planner did not converge: {plan!r}"

    mb_ids = _instance_ids_for_dtype(plan, "metabat2_bins")
    xb_ids = _instance_ids_for_dtype(plan, "maxbin2_bins")
    assert mb_ids, "no metabat2_bins instance produced"
    assert xb_ids, "no maxbin2_bins instance produced"

    assert set(mb_ids).isdisjoint(set(xb_ids)), (
        f"instance_ids leaked across distinct-parent targets: "
        f"metabat2={mb_ids} maxbin2={xb_ids}"
    )

    for step in plan.steps:
        used_ids = {inst.instance_id for inst in step.uses}
        produced_dtypes = set()
        for g in step.produces:
            for inst in g:
                produced_dtypes.add(inst.dtype_name or "")
        if any("metabat2_bins" in d for d in produced_dtypes):
            assert used_ids.isdisjoint(set(xb_ids)), (
                f"metabat2 step consumed maxbin2 outputs: {used_ids & set(xb_ids)}"
            )
        if any("maxbin2_bins" in d for d in produced_dtypes):
            assert used_ids.isdisjoint(set(mb_ids)), (
                f"maxbin2 step consumed metabat2 outputs: {used_ids & set(mb_ids)}"
            )
