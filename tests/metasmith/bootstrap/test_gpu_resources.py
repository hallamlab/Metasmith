from __future__ import annotations

import pytest

from metasmith.env import Environment, Runtime
from metasmith.models.libraries import Gpus, Resources, Size
from metasmith.models.libraries.resources import MemoryLadder


class TestResourcesDeclaration:
    def test_default_is_none_and_renders_nothing_extra(self):
        r = Resources(cpus=4, memory=Size.GB(8))
        assert r.gpus is Gpus.NONE
        assert r.gpu_memory is None
        assert not r.wants_gpu
        assert r.AsNextflowFormat(is_config=True) == [
            "cpus = 4",
            "memory = " + MemoryLadder("'8.00 GB'"),
        ]

    @pytest.mark.parametrize("toggle", [Gpus.OPTIONAL, Gpus.REQUIRED])
    def test_gpu_fields_accepted_and_still_not_rendered(self, toggle):
        plain = Resources(cpus=8, memory=Size.GB(32))
        gpu = Resources(cpus=8, memory=Size.GB(32), gpus=toggle, gpu_memory=Size.GB(40))
        assert gpu.wants_gpu
        assert gpu.AsNextflowFormat(is_config=True) == plain.AsNextflowFormat(is_config=True)

    def test_toggle_values_are_the_serialized_form(self):
        assert [g.value for g in Gpus] == ["none", "optional", "required"]


class TestSlurmPreset:
    @staticmethod
    def _slurm() -> str:
        from metasmith.constants import MODULE_PATH
        return (MODULE_PATH / "nextflow_config/slurm.nf").read_text()

    def test_generic_injection_points_exist(self):
        src = self._slurm()
        assert "clusterOptions = null" in src
        assert "clusterOptionsExtra = ''" in src
        assert "slurmGpuAccount = null" in src

    def test_base_cluster_options_survive_and_extra_appends(self):
        src = self._slurm()
        line = [l for l in src.splitlines() if l.strip().startswith("clusterOptions = { (")]
        assert len(line) == 1, src
        line = line[0]
        assert '?: "--nodes=1 --ntasks=1 --account=${params.slurmAccount}"' in line
        assert "params.process.clusterOptionsExtra" in line

    def test_a_local_step_beside_slurm_steps_runs_here_unarrayed_and_a_pull_cannot_be_ignored(self):
        # The local executor refuses a job array at compile time and aborts the whole
        # run, and a login node has no SLURM_TMPDIR. A setup run's pulls carry the
        # `local` label too; their withName block outranks this withLabel block, and
        # it overrides only the retry and the resume, never the executor or the array.
        from metasmith.models.workflow.nextflow_codegen import PULL_RESOURCES
        block = self._slurm().split("withLabel: 'xlocalx' {")[1].split("}")[0]
        for line in ("executor = 'local'", "array = 0", "scratch = false"):
            assert line in block
        assert "'ignore'" in block
        assert any("'finish'" in x for x in PULL_RESOURCES)
        assert not any(x.split("=")[0].strip() in ("executor", "array", "scratch") for x in PULL_RESOURCES)


class TestEnvironmentGpuArgs:
    def test_docker(self):
        assert Environment(image="x", runtime=Runtime.DOCKER).MakeGpuArgs() == ["--gpus", "all"]

    def test_apptainer(self):
        assert Environment(image="x", runtime=Runtime.APPTAINER).MakeGpuArgs() == ["--nv"]

    def test_mamba_inherits_the_host_devices(self):
        assert Environment(image="x", runtime=Runtime.MAMBA).MakeGpuArgs() == []

    def test_native_needs_no_wrapper_flags(self):
        env = Environment(image="x", runtime=Runtime.DOCKER, native=True)
        assert env.MakeGpuArgs() == []

    @pytest.mark.parametrize(
        "runtime,flag", [(Runtime.DOCKER, "--gpus"), (Runtime.APPTAINER, "--nv")]
    )
    def test_flags_land_in_the_run_command(self, runtime, flag):
        env = Environment(image="docker://x:1", runtime=runtime)
        env.extra_args = env.MakeGpuArgs()
        assert flag in env.MakeRunCommand()


class TestSiteGpuArgs:
    WSL = ["--bind", "/usr/lib/wsl:/usr/lib/wsl", "--env", "LD_LIBRARY_PATH=/usr/lib/wsl/lib"]

    def test_site_args_follow_the_runtime_switch(self):
        env = Environment(image="x", runtime=Runtime.APPTAINER, gpu_args=self.WSL)
        assert env.MakeGpuArgs() == ["--nv"] + self.WSL

    def test_site_args_apply_to_docker_too(self):
        env = Environment(image="x", runtime=Runtime.DOCKER, gpu_args=["--shm-size=8g"])
        assert env.MakeGpuArgs() == ["--gpus", "all", "--shm-size=8g"]

    def test_site_args_are_the_whole_answer_for_native(self):
        env = Environment(image="x", runtime=Runtime.DOCKER, native=True, gpu_args=["--x"])
        assert env.MakeGpuArgs() == ["--x"]

    def test_default_is_empty_so_a_normal_host_is_unchanged(self):
        assert Environment(image="x", runtime=Runtime.APPTAINER).MakeGpuArgs() == ["--nv"]

    def test_agent_round_trips_through_agent_yml(self, tmp_path):
        from metasmith.agents import Agent
        from metasmith.models.remote import Source
        a = Agent(home=Source.FromLocal(tmp_path), gpu_args=list(self.WSL))
        assert Agent.Unpack(a.Pack()).gpu_args == self.WSL

    def test_legacy_agent_yml_without_the_key_still_loads(self):
        from metasmith.agents import Agent
        from metasmith.models.remote import Source
        packed = Agent(home=Source.FromLocal("/tmp/x")).Pack()
        packed.pop("gpu_args")
        assert Agent.Unpack(packed).gpu_args == []
