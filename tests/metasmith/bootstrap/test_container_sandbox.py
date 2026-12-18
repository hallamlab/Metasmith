from pathlib import Path

from metasmith.env import ContainerDef, Environment, Rootfs, Runtime


def _env(image, runtime, *, container_cache=Path('./'), binds=None, **kw) -> Environment:
    return Environment(
        image=image, runtime=runtime,
        container=ContainerDef(cache=container_cache, workdir=Path('/ws'), binds=list(binds or [])),
        **kw,
    )


def _apptainer(**kw) -> Environment:
    return _env("docker://quay.io/example/tool:1.0", Runtime.APPTAINER, **kw)


class TestRunCommandSwitch:
    def test_forced_modes_name_their_artifact_outright(self):
        sif_env = _apptainer(container_cache=Path("/cache"), rootfs=Rootfs.SIF)
        cmd = sif_env.MakeRunCommand(local=True)
        assert cmd.endswith(f'"{sif_env.GetLocalPath()}"')
        assert ".sandbox" not in cmd and "if [ -d" not in cmd

        box_env = _apptainer(container_cache=Path("/cache"), rootfs=Rootfs.SANDBOX)
        cmd = box_env.MakeRunCommand(local=True)
        assert cmd.endswith(f'"{box_env.GetSandboxPath()}"')
        assert ".sif" not in cmd and "if [ -d" not in cmd
