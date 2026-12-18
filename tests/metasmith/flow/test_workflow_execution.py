from metasmith.models.workflow import Case
from pathlib import Path

from metasmith.models.libraries import (
    DataInstanceLibrary,
    TransformInstanceLibrary,
)
from metasmith.models.solver import Transform
from metasmith.models.workflow import WorkflowPlan

from tests.metasmith.support import create_transform_library


class TestGroupbyBehavior:
    def test_groupby_partitions_by_sample(
        self, tmp_path, mock_samples, mock_types
    ):
        transforms = {
            "processor": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
asm = model.AddRequirement(lib.GetType("mock::assembly"))
out = model.AddProduct(lib.GetType("mock::bam"))

def protocol(context: ExecutionContext):
    # Each sample should be processed independently
    return ExecutionResult(manifest=[{out: Path("out.bam")}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=asm)
'''
        }

        tr_lib = create_transform_library(tmp_path, mock_types, transforms)

        given = [[sv] for sv in mock_samples.AsSamples("mock::assembly")]

        target_model = Transform()
        target_model.AddRequirement(properties={"bam"})
        target_names = ["bam"]

        plan = WorkflowPlan.Generate(
            cases=Case.ByShape(given, target=target_model, target_names=target_names),
            transforms=[tr_lib],
        )

        assert isinstance(plan, WorkflowPlan)

        assert len(plan.steps) == 1

        step = plan.steps[0]
        assembly_uses = [
            u for u in step.uses if "assembly" in u.dtype_name
        ]
        assert len(assembly_uses) == 3, f"Expected 3 assemblies, got {len(assembly_uses)}"


class TestWorkflowGeneration:
    def test_empty_workflow_when_target_satisfied(
        self, tmp_path, mock_types
    ):
        lib_path = tmp_path / "satisfied.xgdb"
        lib = DataInstanceLibrary(lib_path)
        lib.AddTypeLibrary(mock_types, namespace="mock")

        sample_dir = lib.location / "sample_00"
        sample_dir.mkdir(parents=True)
        (sample_dir / "output.bam").write_text("already exists")

        lib.AddItem(Path("sample_00/output.bam"), "mock::bam")
        lib.Save()
        # Read it back: a plan refuses a given whose identity this process minted.
        lib = DataInstanceLibrary.Load(lib.location)

        tr_lib_path = tmp_path / "tr_satisfied"
        transforms = {
            "alignment": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
asm = model.AddRequirement(lib.GetType("mock::assembly"))
out = model.AddProduct(lib.GetType("mock::bam"))

def protocol(context: ExecutionContext):
    return ExecutionResult(manifest=[{out: Path("out.bam")}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=asm)
'''
        }

        tr_lib = create_transform_library(tr_lib_path, mock_types, transforms)

        given = [[sv] for sv in lib.AsSamples("mock::bam")]

        target_model = Transform()
        target_model.AddRequirement(properties={"bam"})
        target_names = ["bam"]

        plan = WorkflowPlan.Generate(
            cases=Case.ByShape(given, target=target_model, target_names=target_names),
            transforms=[tr_lib],
        )

        assert isinstance(plan, WorkflowPlan)
        assert len(plan.steps) == 0, f"Expected 0 steps, got {len(plan.steps)}"

    def test_multiple_transform_libraries(
        self, tmp_path, mock_samples, mock_types
    ):
        transforms1 = {
            "alignment": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
asm = model.AddRequirement(lib.GetType("mock::assembly"))
out = model.AddProduct(lib.GetType("mock::bam"))

def protocol(context: ExecutionContext):
    return ExecutionResult(manifest=[{out: Path("out.bam")}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=asm)
'''
        }

        transforms2 = {
            "metabat2": '''
from pathlib import Path
from metasmith.models.libraries import (
    TransformInstanceLibrary,
    TransformInstance,
    ExecutionContext,
    ExecutionResult,
)
from metasmith.models.solver import Transform

lib = TransformInstanceLibrary.ResolveParentLibrary(__file__)
model = Transform()
asm = model.AddRequirement(lib.GetType("mock::assembly"))
bam = model.AddRequirement(lib.GetType("mock::bam"))
out = model.AddProduct(lib.GetType("mock::metabat2_bins"))

def protocol(context: ExecutionContext):
    return ExecutionResult(manifest=[{out: Path("bins.fa")}], success=True)

TransformInstance(protocol=protocol, model=model, group_by=asm)
'''
        }

        lib1_dir = tmp_path / "lib1"
        lib2_dir = tmp_path / "lib2"

        tr_lib1 = create_transform_library(lib1_dir, mock_types, transforms1)
        tr_lib2 = create_transform_library(lib2_dir, mock_types, transforms2)

        given = [[sv] for sv in mock_samples.AsSamples("mock::assembly")]

        target_model = Transform()
        target_model.AddRequirement(properties={"bins", "method:metabat2"})
        target_names = ["metabat2_bins"]

        plan = WorkflowPlan.Generate(
            cases=Case.ByShape(given, target=target_model, target_names=target_names),
            transforms=[tr_lib1, tr_lib2],
        )

        assert isinstance(plan, WorkflowPlan)
        assert len(plan.steps) == 2, f"Expected 2 steps, got {len(plan.steps)}"

        transform_names = {s.transform.name for s in plan.steps}
        assert "alignment" in transform_names
        assert "metabat2" in transform_names
