import json
from pathlib import Path


from metasmith.constants import AgentPaths
from metasmith.env import Runtime
from metasmith.models.workflow import NextflowGenContext


class TestWorkflowStaging:
    def test_stage_creates_input_csvs(self, simple_workflow_task, tmp_path):
        task = simple_workflow_task
        work_dir = tmp_path / "stage_csv"
        work_dir.mkdir(parents=True)

        context = NextflowGenContext(
            workflow_file=AgentPaths.NXF_WORKFLOW,
            work_dir=work_dir,
            external_work=work_dir,
            home_dir=Path("/msm_home"),
            external_home=work_dir.parent,
            runtime=Runtime.DOCKER,
            resources_file=AgentPaths.NXF_RES,
        )
        task.PrepareNextflow(context)

        inputs_dir = work_dir / "inputs"
        assert inputs_dir.exists(), "inputs/ directory should exist"

        csv_files = list(inputs_dir.iterdir())
        assert len(csv_files) > 0, "Should have at least one input CSV"

        for csv_file in csv_files:
            content = csv_file.read_text().strip()
            assert len(content) > 0, f"{csv_file.name} should not be empty"

        ids_dir = work_dir / "input_ids"
        assert not ids_dir.exists(), "input_ids/ sidecar should no longer be written"

        lineage_file = work_dir / "workflow.lineage_of_given.json"
        assert lineage_file.exists(), "lineage file should exist"
        assert isinstance(json.loads(lineage_file.read_text()), dict)
