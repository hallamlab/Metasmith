from pathlib import Path
from unittest.mock import MagicMock

from metasmith.models.libraries import (
    DataInstance,
    DataInstanceLibrary,
    ContextPath,
    ContextData,
    ExecutionContext,
)
from metasmith.models.solver import Dependency, Endpoint
from metasmith.constants import AgentPaths
from metasmith.env import Runtime


def _make_lib(tmp_path: Path, name: str = "lib") -> DataInstanceLibrary:
    loc = tmp_path / name
    return DataInstanceLibrary(loc)


def _make_instance(path: Path, lib: DataInstanceLibrary, dtype_name: str = "ns::t") -> DataInstance:
    ep = Endpoint(properties={"x"})
    return DataInstance(path=path, dtype=ep, dtype_name=dtype_name, parent_lib=lib)


def _make_dependency(name: str) -> Dependency:
    return Dependency(properties={name}, parents=set())


class TestResolvePath:
    def test_only_a_relative_path_resolves_against_the_library(self, tmp_path):
        lib = _make_lib(tmp_path, "mylib")
        resolved = _make_instance(Path("sample1/reads.fq"), lib).ResolvePath()
        assert resolved == lib.location / "sample1/reads.fq"
        assert resolved.is_absolute()
        assert _make_instance(Path("/scratch/data/file.txt"), lib).ResolvePath() == Path("/scratch/data/file.txt")


class TestGetContainerModelBatchBinds:
    def _make_context_path(self, external: Path, container: Path | None = None) -> ContextPath:
        if container is None:
            container = external
        return ContextPath(local=external, external=external, container=container)

    def _make_context(self, batch_inputs: list[dict]) -> ExecutionContext:
        return ExecutionContext(
            _inputs=batch_inputs,
            _get_output_paths=lambda *a: None,
            external_shell=MagicMock(),
            external_cwd=Path("/ws"),
            external_agent_home=Path("/hpc/msm_home"),
            _environment=Runtime.APPTAINER,
        )

    def _call_get_container(self, ctx, image_dep, tmp_path):
        sif = tmp_path / "tool.sif"
        sif.write_bytes(b"\x00\x01\x02\x03")
        ctx._inputs[ctx._batch_index][image_dep].path = ContextPath(
            local=sif, external=Path("/hpc/containers/tool.sif"), container=Path("/hpc/containers/tool.sif")
        )
        ctx._inputs[ctx._batch_index][image_dep].input_group[0] = ctx._inputs[ctx._batch_index][image_dep].path
        return ctx.GetContainerModel(image_dep)

    def test_single_batch_binds(self, tmp_path):
        dep = _make_dependency("reads")
        image_dep = _make_dependency("image")
        image_path = self._make_context_path(Path("/hpc/containers/tool.sif"))

        cp = self._make_context_path(
            external=Path("/data/batch0/reads.fq"),
            container=Path("/data/batch0/reads.fq"),
        )
        batch = [{
            dep: ContextData(input_group=[cp], endpoint=Endpoint(properties={"reads"}), type_name="reads"),
            image_dep: ContextData(input_group=[image_path], endpoint=Endpoint(properties={"image"}), type_name="image"),
        }]
        ctx = self._make_context(batch)
        container = self._call_get_container(ctx, image_dep, tmp_path)
        bind_srcs = [str(s) for s, _ in container.container.binds]
        assert any("/data/batch0" in s for s in bind_srcs), f"Expected /data/batch0 in binds, got {bind_srcs}"

    def test_multi_batch_binds_all_collected(self, tmp_path):
        dep = _make_dependency("reads")
        image_dep = _make_dependency("image")

        batches = []
        for i in range(3):
            image_path = self._make_context_path(Path("/hpc/containers/tool.sif"))
            cp = self._make_context_path(
                external=Path(f"/data/project{i}/reads.fq"),
                container=Path(f"/data/project{i}/reads.fq"),
            )
            batches.append({
                dep: ContextData(input_group=[cp], endpoint=Endpoint(properties={"reads"}), type_name="reads"),
                image_dep: ContextData(input_group=[image_path], endpoint=Endpoint(properties={"image"}), type_name="image"),
            })

        ctx = self._make_context(batches)
        container = self._call_get_container(ctx, image_dep, tmp_path)
        bind_srcs = [str(s) for s, _ in container.container.binds]

        has_data = any("/data" in s for s in bind_srcs)
        assert has_data, f"Expected /data paths in binds, got {bind_srcs}"

    def test_home_root_paths_excluded(self, tmp_path):
        dep = _make_dependency("config")
        image_dep = _make_dependency("image")

        image_path = self._make_context_path(Path("/hpc/containers/tool.sif"))
        cp = self._make_context_path(
            external=Path("/hpc/msm_home/config.yml"),
            container=AgentPaths.HOME_ROOT / "config.yml",
        )
        batch = [{
            dep: ContextData(input_group=[cp], endpoint=Endpoint(properties={"config"}), type_name="config"),
            image_dep: ContextData(input_group=[image_path], endpoint=Endpoint(properties={"image"}), type_name="image"),
        }]
        ctx = self._make_context(batch)
        container = self._call_get_container(ctx, image_dep, tmp_path)
        assert [Path(s) for s, _ in container.container.binds].count(Path("/hpc/msm_home")) == 1
