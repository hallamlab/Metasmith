from pathlib import Path

import pytest

from metasmith.coms.terminals import ShellResult
from metasmith.env import Runtime
from metasmith.models.libraries import ContextData, ContextPath, ExecutionContext
from metasmith.models.solver import Dependency, Endpoint
import metasmith.models.libraries.execution as libraries_mod


FIXED_ID = "MAMBAID00000"


class RecordingShell:
    def __init__(self):
        self.calls: list[str] = []

    def Exec(self, cmd: str, timeout=None, history: bool = False) -> ShellResult:
        self.calls.append(cmd)
        Path(f"exitcode.{FIXED_ID}").write_text("0\n")
        return ShellResult(out=[], err=[])

    def ExecAsync(self, cmd: str) -> str:
        return "key"

    def AwaitDone(self, timeout=None, _key=None):
        pass


def _dep(name: str) -> Dependency:
    return Dependency(properties={name}, parents=set())


def test_mamba_exec_no_relay_identity_cwd(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "_metasmith").mkdir()
    monkeypatch.setattr(libraries_mod, "GenerateId", lambda *a, **k: FIXED_ID)

    env_file = tmp_path / "tool.condaenv"
    env_file.write_text("checkm-1.2.0\n")
    image_dep = _dep("env")
    cp = ContextPath(local=env_file, external=env_file, container=env_file)
    cd = ContextData(input_group=[cp], endpoint=Endpoint(properties={"env"}), type_name="env")

    real_cwd = tmp_path
    ctx = ExecutionContext(
        _inputs=[{image_dep: cd}],
        _get_output_paths=lambda *a: None,
        external_shell=RecordingShell(),
        external_cwd=real_cwd,
        external_agent_home=tmp_path / "msm_home",
        _environment=Runtime.MAMBA,
    )
    shell: RecordingShell = ctx.external_shell  # type: ignore[assignment]

    model = ctx.GetContainerModel(image_dep)
    assert model.runtime == Runtime.MAMBA
    assert model.container.binds == []
    assert Path(model.container.workdir) == real_cwd

    ctx.ExecWithEnv(image_dep, "checkm version")

    assert len(shell.calls) == 1
    run_cmd = shell.calls[0]
    assert run_cmd.startswith("mamba run -n checkm-1.2.0 bash ")
    assert "docker" not in run_cmd and "apptainer" not in run_cmd
    assert "msm_relay" not in run_cmd

    bounce = next((tmp_path / "_metasmith").glob(".bounce.*"))
    body = bounce.read_text()
    assert f"cd {real_cwd}" in body
    assert "cd /ws" not in body


def _context(tmp_path, runtime):
    env_file = tmp_path / "tool.env"
    env_file.write_text("checkm-1.2.0\n")
    image_dep = _dep("env")
    cp = ContextPath(local=env_file, external=env_file, container=env_file)
    cd = ContextData(input_group=[cp], endpoint=Endpoint(properties={"env"}), type_name="env")
    ctx = ExecutionContext(
        _inputs=[{image_dep: cd}],
        _get_output_paths=lambda *a: None,
        external_shell=RecordingShell(),
        external_cwd=tmp_path,
        external_agent_home=tmp_path / "msm_home",
        _environment=runtime,
    )
    return ctx, image_dep


def test_mount_names_the_host_path_and_binds_nothing_under_mamba(tmp_path):
    ctx, image_dep = _context(tmp_path, Runtime.MAMBA)
    db = ctx.Mount(Path("/refs/uniref50"), "/db")
    assert f"--db {db}/uniref50.dmnd" == "--db /refs/uniref50/uniref50.dmnd"
    model = ctx.GetContainerModel(image_dep, binds=[db])
    assert model.container.binds == []


def test_mount_names_the_container_path_and_binds_it_under_docker(tmp_path):
    ctx, image_dep = _context(tmp_path, Runtime.DOCKER)
    db = ctx.Mount(Path("/refs/uniref50"), "/db")
    assert f"--db {db}/uniref50.dmnd" == "--db /db/uniref50.dmnd"
    model = ctx.GetContainerModel(image_dep, binds=[db])
    assert (Path("/refs/uniref50"), Path("/db")) in [
        (Path(str(s)), Path(str(d))) for s, d in model.container.binds
    ]


def test_a_raw_bind_still_refuses_under_mamba(tmp_path):
    ctx, image_dep = _context(tmp_path, Runtime.MAMBA)
    with pytest.raises(AssertionError, match="context.Mount"):
        ctx.GetContainerModel(image_dep, binds=[(Path("/refs"), Path("/db"))])


def test_no_shipped_transform_passes_a_raw_bind():
    import ast
    root = Path(__file__).resolve().parents[3] / "src" / "metasmith_libraries" / "transforms"
    raw = []
    for p in sorted(root.rglob("*.py")):
        if "_metadata" in p.parts: continue
        for node in ast.walk(ast.parse(p.read_text())):
            if not isinstance(node, ast.Call): continue
            for kw in node.keywords:
                if kw.arg == "binds" and isinstance(kw.value, ast.List) and any(
                    isinstance(e, ast.Tuple) for e in kw.value.elts
                ):
                    raw.append(f"{p.relative_to(root)}:{node.lineno}")
    assert not raw, f"raw binds assert under MAMBA, use context.Mount: {raw}"
