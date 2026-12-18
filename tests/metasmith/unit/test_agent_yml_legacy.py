from pathlib import Path

import pytest
import yaml

from metasmith.agents import Agent
from metasmith.env import Runtime
from metasmith.models.remote import Source


def _legacy_yaml(tmp_path: Path, *, runtime: str, container: str) -> Path:
    home = Source.FromLocal(tmp_path)
    data = {
        "setup_commands": [],
        "home": home.Pack(),
        "container": container,
        "runtime": runtime,
    }
    p = tmp_path / "agent.yml"
    p.write_text(yaml.dump(data))
    return p


@pytest.mark.parametrize("runtime", [Runtime.APPTAINER, Runtime.DOCKER])
def test_a_legacy_yaml_loads(tmp_path, runtime):
    p = _legacy_yaml(
        tmp_path,
        runtime=runtime.name,
        container="docker://quay.io/hallamlab/metasmith:9.9.9-deadbee",
    )
    agent = Agent.Load(p)
    assert agent.runtime == runtime
    assert agent.container == "docker://quay.io/hallamlab/metasmith:9.9.9-deadbee"
    assert agent.native is False
    assert agent.default_preset is None
    assert agent.default_params == {}


def test_mamba_native_round_trip(tmp_path):
    agent = Agent(
        home=Source.FromLocal(tmp_path),
        runtime=Runtime.MAMBA,
        native=True,
        container="docker://quay.io/hallamlab/metasmith:9.9.9-deadbee",
    )
    packed = agent.Pack()
    assert packed["runtime"] == "MAMBA"
    assert packed["native"] is True
    assert packed["container"] == "docker://quay.io/hallamlab/metasmith:9.9.9-deadbee"

    reloaded = Agent.Unpack(agent.Pack())
    assert reloaded.runtime == Runtime.MAMBA
    assert reloaded.native is True
    assert reloaded.container == agent.container
    assert reloaded._environment().needs_relay is False


def test_default_preset_round_trips(tmp_path):
    agent = Agent(home=Source.FromLocal(tmp_path), default_preset="slurm")
    assert agent.Pack()["default_preset"] == "slurm"
    assert Agent.Unpack(agent.Pack()).default_preset == "slurm"
    assert "default_preset" not in Agent(home=Source.FromLocal(tmp_path)).Pack()


def test_default_params_round_trip_as_a_mapping(tmp_path):
    agent = Agent(
        home=Source.FromLocal(tmp_path),
        default_params={"slurmAccount": "st-you-1", "process_tries": 3},
    )
    p = tmp_path / "agent.yml"
    agent.Save(p)
    packed = yaml.safe_load(p.read_text())["default_params"]
    assert packed == {"slurmAccount": "st-you-1", "process_tries": 3}
    assert Agent.Load(p).default_params == packed
    assert "default_params" not in Agent(home=Source.FromLocal(tmp_path)).Pack()
