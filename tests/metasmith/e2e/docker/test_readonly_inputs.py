from __future__ import annotations

import pytest

from metasmith.coms.terminals import LiveShell
from metasmith.constants import AgentPaths
from metasmith.env import Runtime
from metasmith.models.libraries import ContextData, ContextPath, ExecutionContext
from metasmith.models.solver import Dependency, Endpoint


IMAGE = "docker://docker.io/library/bash:5.2"


@pytest.fixture(scope="session")
def image_store(tmp_path_factory):
    return tmp_path_factory.mktemp("apptainer_store")


def _slot(name: str, path: ContextPath):
    return Dependency(properties={name}, parents=set()), ContextData(
        input_group=[path], endpoint=Endpoint(properties={name}), type_name=name,
    )


def _outside(p):
    return ContextPath(local=p, external=p, container=p)


# Apptainer applies mounts in order, so a temporary folder above and one below an
# input's folder fail for opposite orders.
@pytest.mark.parametrize("tmpdir", ["data/tmp", "."])
def test_a_tool_cannot_change_what_it_was_given(runtime, tmpdir, tmp_path, monkeypatch, image_store):
    home, data = tmp_path/"agent_home", tmp_path/"data"
    work, staging = home/"runs/k/work", home/"cache/staging/t/m"
    tmp = tmp_path/tmpdir
    for d in (home/"earlier", work/"own", data/"tmp", tmp):
        d.mkdir(parents=True, exist_ok=True)
    env_decl = home/"tool.env"
    env_decl.write_text(f"container: {IMAGE}\n")
    given = {"outside": data/"ref.txt", "earlier": home/"earlier/result.txt", "secret": tmp_path/"secret/pw"}
    for p in given.values():
        p.parent.mkdir(exist_ok=True)
        p.write_text("original\n")
        p.chmod(0o666)
    monkeypatch.chdir(work)
    monkeypatch.setenv("TMPDIR", str(tmp))
    monkeypatch.setenv("APPTAINER_CACHEDIR", str(image_store))

    def in_home(p):
        return ContextPath(local=p, external=p, container=AgentPaths.HOME_ROOT/p.relative_to(home))

    image, image_data = _slot("image", in_home(env_decl))
    ref, ref_data = _slot("ref", _outside(given["outside"]))
    earlier, earlier_data = _slot("earlier", in_home(given["earlier"]))
    with LiveShell() as shell:
        context = ExecutionContext(
            _inputs=[{image: image_data, ref: ref_data, earlier: earlier_data}],
            _get_output_paths=lambda *a: None,
            external_shell=shell,
            external_cwd=work,
            external_agent_home=home,
            _environment=runtime,
            _get_staging_dir=lambda _: in_home(staging),
        )
        secret = context.Mount(given["secret"], "/run/secrets/pw")
        own = context.Mount(work/"own", "/opt/own")
        stage = context.StagingDir()
        targets = [context.Input(ref).container, context.Input(earlier).container, secret]
        context.ExecWithEnv(
            env=image,
            binds=[secret, own],
            cmd="\n".join([
                *(f"cat {t} >>/ws/read.txt; (echo changed >>{t}) 2>>/ws/refused.txt || true" for t in targets),
                *(f"rm -f {t} 2>/dev/null || true" for t in targets),
                *(f"echo ok >{d}/written" for d in ("/ws", "$TMPDIR", own, stage.container)),
            ]),
        )

    assert {k: p.read_text() for k, p in given.items()} == dict.fromkeys(given, "original\n")
    assert (work/"read.txt").read_text() == "original\n"*len(given)
    assert (work/"refused.txt").read_text().count("Read-only file system") == len(given)
    for d in (work, tmp, work/"own", staging):
        assert (d/"written").read_text() == "ok\n"
