from __future__ import annotations

from pathlib import Path
from unittest import mock

import pytest

from metasmith.models.libraries import (
    DataInstanceLibrary,
    DataTypeLibrary,
    TransformInstanceLibrary,
)
from metasmith.models.solver import Endpoint
from metasmith.testing.mock_transforms import alignment_transform

from metasmith.ops import (
    agent as op_agent,
    data as op_data,
    runtime as op_runtime,
    transforms as op_transforms,
    workflow as op_workflow,
)


@pytest.fixture
def tutorial_types(tmp_path) -> Path:
    types = DataTypeLibrary()
    types["sample_metadata"] = Endpoint(properties={"sample_metadata"})
    types["reads"] = Endpoint(properties={"reads"})
    types["assembly"] = Endpoint(properties={"assembly"})
    types["bam"] = Endpoint(properties={"bam"})
    p = tmp_path / "mock.yml"
    types.Save(p)
    return p


@pytest.fixture
def workspace(tmp_path) -> str:
    ws = tmp_path / "ws"
    ws.mkdir()
    return str(ws)


@pytest.fixture
def transform_lib(tmp_path, tutorial_types) -> TransformInstanceLibrary:
    from tests.metasmith.support import create_transform_library
    return create_transform_library(tmp_path / "transforms", tutorial_types, alignment_transform())


@pytest.fixture
def samples_lib(tmp_path, tutorial_types) -> Path:
    lib_path = tmp_path / "samples.xgdb"
    lib = DataInstanceLibrary(lib_path)
    lib.AddTypeLibrary(tutorial_types, namespace="mock")
    for i in range(3):
        sid = f"s{i:02d}"
        (lib.location / sid).mkdir(parents=True)
        (lib.location / sid / "reads.fq").write_text(f"@{sid}\nACGT\n")
        (lib.location / sid / "assembly.fa").write_text(f">{sid}\nACGT\n")
        reads = lib.AddItem(Path(f"{sid}/reads.fq"), "mock::reads")
        lib.AddItem(Path(f"{sid}/assembly.fa"), "mock::assembly", parents=[reads])
    lib.Save()
    return lib_path


class TestMyFirstAgentReplay:
    def test_build_input_library_from_scratch(self, tutorial_types, tmp_path):
        lib_path = tmp_path / "tutorial_inputs.xgdb"
        r = op_data.create_library(str(lib_path), type_library_paths=[str(tutorial_types)], purge=True)
        ns = r["type_namespaces"][0]
        for sid in ("K12", "Sakai", "O157"):
            res = op_data.add_value(
                str(lib_path), name=sid, value=f"GCF_{sid}",
                dtype=f"{ns}::sample_metadata",
            )
            assert res["dtype"] == f"{ns}::sample_metadata"

    def test_stage_run_wait_lifecycle(
        self, tmp_path, samples_lib, transform_lib, workspace,
    ):
        plan = op_workflow.plan_workflow(
            data_library=str(samples_lib),
            sample_type="mock::assembly",
            target_types=["mock::bam"],
            transform_libraries=[str(transform_lib.location)],
            workspace=workspace,
        )
        task_key = plan["task_key"]

        agent_path = tmp_path / "smith.yml"
        op_agent.save_agent(str(agent_path), home_uri=str(tmp_path / "home"))

        with mock.patch.object(op_runtime, "load_agent") as mload:
            fake = mock.MagicMock()
            fake.WaitForWorkflow.return_value = {
                "task_key": task_key, "status": "completed",
                "run_dir": "/fake/run", "elapsed_s": 1.2, "last_log_mtime": 0.0,
                "tail": ["run completed at 2026-05-18T03:18Z"],
            }
            fake.TailWorkflowLog.return_value = {
                "task_key": task_key, "source": "main", "run": None,
                "run_dir": "/fake/run", "file": "/fake/run/main.log",
                "exists": True, "lines": ["nextflow start", "nextflow finish"],
            }
            fake.CancelWorkflow.return_value = {
                "task_key": task_key, "method": "noop", "killed_pid": None,
                "status": "not_running", "detail": "PID.lock not present",
            }
            mload.return_value = fake

            staged = op_runtime.stage(str(agent_path), task_key, workspace=workspace)
            assert staged["status"] == "staged"
            fake.StageWorkflow.assert_called_once()

            ran = op_runtime.run(str(agent_path), task_key)
            assert ran["status"] == "running"
            fake.RunWorkflow.assert_called_once()

            waited = op_runtime.wait(str(agent_path), task_key, timeout_s=5)
            assert waited["status"] == "completed"

            tail = op_runtime.tail(str(agent_path), task_key, source="main", lines=10)
            assert tail["exists"] is True
            assert "nextflow finish" in tail["lines"][-1]

            cancel = op_runtime.cancel(str(agent_path), task_key)
            assert cancel["status"] == "not_running"


class TestCustomTransformsReplay:
    def test_propagate_types(self, transform_lib, tutorial_types):
        r = op_transforms.propagate_types(str(transform_lib.location), [str(tutorial_types)])
        assert r["library"] == str(transform_lib.location)
