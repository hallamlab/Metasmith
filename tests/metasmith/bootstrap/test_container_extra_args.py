from pathlib import Path

from metasmith.env import ContainerDef, Environment, Runtime


def _env(runtime, *, binds=None, **kw) -> Environment:
    return Environment(
        image="docker://example/tool:1.0", runtime=runtime,
        container=ContainerDef(workdir=Path("/ws"), binds=list(binds or [])),
        **kw,
    )


def _docker(**kw) -> Environment:
    return _env(Runtime.DOCKER, **kw)


def _apptainer(**kw) -> Environment:
    return _env(Runtime.APPTAINER, **kw)


class TestExtraArgsRendering:
    def test_docker_extra_args_sit_between_the_built_in_flags_and_the_image(self):
        cmd = _docker(
            binds=[(Path("/host/data"), Path("/data"))],
            extra_args=["--gpus", "all", "--shm-size=8g", "-e", "FOO=bar"],
        ).MakeRunCommand()
        extra = cmd.index("--gpus all --shm-size=8g -e FOO=bar")
        assert cmd.index('source="/host/data"') < extra < cmd.index("example/tool:1.0")
        assert cmd.index("--network=host") < extra

    def test_apptainer_extra_args_appear_before_image(self):
        cmd = _apptainer(extra_args=["--nv", "--env", "FOO=bar"]).MakeRunCommand()
        assert cmd.index("--nv --env FOO=bar") < cmd.index("docker://example/tool:1.0")
