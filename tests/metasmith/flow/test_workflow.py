from __future__ import annotations
from pathlib import Path

import pytest

from metasmith.models.libraries import (
    DataInstanceLibrary,
    DataTypeLibrary,
    Resources,
    Size,
    TransformInstance,
)
from metasmith.models.solver import Endpoint, Transform
from metasmith.models.workflow import WorkflowStep


def _mock_protocol(_ctx):  # pragma: no cover — never executed by these tests
    return None


def _make_lib(tmp_path: Path, *, name="samples.xgdb") -> DataInstanceLibrary:
    lib = DataInstanceLibrary(tmp_path / name)
    types = DataTypeLibrary()
    types["read_a"] = Endpoint(properties={"read", "side_a"})
    types["read_b"] = Endpoint(properties={"read", "side_b"})
    types["asm"] = Endpoint(properties={"asm"})
    types["annot"] = Endpoint(properties={"annot"})
    lib.AddTypeLibrary(namespace="mock", lib=types)
    return lib


def _build_step(tmp_path: Path) -> WorkflowStep:
    lib = _make_lib(tmp_path)

    model = Transform()
    dep_in_a = model.AddRequirement(properties={"read", "side_a"})
    dep_in_b = model.AddRequirement(properties={"read", "side_b"})
    dep_out = model.AddProduct(properties={"asm"})

    tlib = type("FakeTransformLib", (), {"GetKey": lambda self: "fakelib"})()
    tr = TransformInstance(
        protocol=_mock_protocol,
        model=model,
        group_by=dep_in_a,
        name="mock_tool",
        resources=Resources(cpus=1, memory=Size.GB(1)),
    )

    (lib.location / "a.fastq").write_text("a")
    (lib.location / "b.fastq").write_text("b")
    (lib.location / "out.fa").write_text("o")
    lib.AddItem(Path("a.fastq"), "mock::read_a")
    lib.AddItem(Path("b.fastq"), "mock::read_b")
    lib.AddItem(Path("out.fa"), "mock::asm")
    inst_a = lib.Get(Path("a.fastq"))
    inst_b = lib.Get(Path("b.fastq"))
    inst_out = lib.Get(Path("out.fa"))

    step = WorkflowStep(
        order=1,
        dependency_map={
            dep_in_a: [inst_a],
            dep_in_b: [inst_b],
            dep_out: [inst_out],
        },
        transform=tr,
        transform_library=tlib,
    )
    step._test_deps = (dep_in_a, dep_in_b, dep_out)
    step._test_insts = (inst_a, inst_b, inst_out)
    step._test_lib = lib
    return step


def test_dependency_map_setter_auto_refreshes_views(tmp_path):
    step = _build_step(tmp_path)
    dep_in_a, dep_in_b, dep_out = step._test_deps
    inst_a, inst_b, inst_out = step._test_insts

    assert step.uses == [inst_a, inst_b]
    assert step.produces == [[inst_out]]

    step.dependency_map = {dep_in_b: [inst_b], dep_out: [inst_out]}
    assert step.uses == [inst_b]
    assert step.produces == [[inst_out]]

    step.dependency_map = {dep_in_a: [inst_a], dep_in_b: [inst_b], dep_out: []}
    assert step.uses == [inst_a, inst_b]
    assert step.produces == [[]]

    assert "_dependency_map" in step.__dict__
    assert "dependency_map" not in step.__dict__


def test_workflow_step_pack_unpack_roundtrip(tmp_path):
    step = _build_step(tmp_path)
    packed = step.Pack()
    assert packed["order"] == 1
    assert packed["schema"] == "v2"
    assert set(packed["instances"].keys()) == {
        inst.instance_id for inst in step._test_insts
    }
    for dep_key, ids in packed["dependency_map"].items():
        for iid in ids:
            assert iid in packed["instances"], (
                f"dependency_map id {iid} ({dep_key}) absent from instances"
            )
    assert "::" in packed["transform"]
