from metasmith.models.workflow import Case

from metasmith.models.solver import Transform
from metasmith.models.workflow import WorkflowPlan, WorkflowTask
from metasmith.testing.transform_harness import TransformHarness
from metasmith.testing.mock_transforms import (
    alignment_transform,
)

from tests.metasmith.support import create_transform_library


def _make_task(mock_samples, mock_types, tmp_path, transforms, target_props, target_name):
    tr_lib = create_transform_library(tmp_path, mock_types, transforms)
    given = [[sv] for sv in mock_samples.AsSamples("mock::assembly")]
    target_model = Transform()
    target_model.AddRequirement(properties=target_props)
    target_names = [target_name]

    plan = WorkflowPlan.Generate(
        cases=Case.ByShape(given, target=target_model, target_names=target_names),
        transforms=[tr_lib],
    )
    assert isinstance(plan, WorkflowPlan)
    return WorkflowTask(
        ok=True,
        plan=plan,
        data_libraries=[mock_samples],
        transform_libraries=[tr_lib],
    )


class TestHarnessBasic:
    def test_simple_transform_produces_output(self, mock_samples, mock_types, tmp_path):
        task = _make_task(
            mock_samples, mock_types, tmp_path / "basic",
            alignment_transform(), {"bam"}, "bam",
        )
        harness = TransformHarness(
            task=task,
            step_index=1,
            work_dir=tmp_path / "work_basic",
        )
        result = harness.run()
        assert result.success
        assert len(result.manifest) > 0

        has_output = any(
            (harness.work_dir / p).exists() if not p.is_absolute() else p.exists()
            for m in result.manifest
            for p in m.values()
        )
        assert has_output, "Transform should produce at least one output file"
