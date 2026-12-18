from __future__ import annotations

from metasmith.models.workflow import Case
from pathlib import Path


from metasmith.env import Rootfs
from metasmith.models.solver import Transform
from metasmith.models.workflow import WorkflowPlan, WorkflowTask
from metasmith.testing.mock_transforms import alignment_transform, binner_transforms

from tests.metasmith.support import create_transform_library

from .conftest import stage_task


def _stage(tmp_path, mock_samples, mock_types, rootfs=None):
    transforms = alignment_transform() | binner_transforms()
    tr_lib = create_transform_library(tmp_path / "tr", mock_types, transforms)
    given = [[sv] for sv in mock_samples.AsSamples("mock::assembly")]
    target_model = Transform()
    target_model.AddRequirement(properties={"bins", "method:metabat2"})
    plan = WorkflowPlan.Generate(
        cases=Case.ByShape(given, target=target_model, target_names=["metabat2_bins"]),
        transforms=[tr_lib],
    )
    assert isinstance(plan, WorkflowPlan), plan
    task = WorkflowTask(ok=True, plan=plan, data_libraries=[mock_samples], transform_libraries=[tr_lib])
    return stage_task(task, rootfs=rootfs)


def _metas(workspace: Path, staged: WorkflowTask) -> list[str]:
    return [(workspace / f"workflow.step_{s.order}.meta").read_text() for s in staged.plan.steps]


def test_no_override_writes_no_line(virtual_runtime, tmp_path, mock_samples, mock_types):
    _, workspace, staged = _stage(tmp_path, mock_samples, mock_types)
    metas = _metas(workspace, staged)
    assert metas
    for m in metas:
        assert "rootfs" not in m


def test_override_reaches_every_step(virtual_runtime, tmp_path, mock_samples, mock_types):
    _, workspace, staged = _stage(tmp_path, mock_samples, mock_types, rootfs=Rootfs.SANDBOX)
    metas = _metas(workspace, staged)
    assert metas
    for m in metas:
        assert "rootfs sandbox" in m.splitlines()
