import pytest

from metasmith.env import Runtime
from metasmith.models.libraries import ResolveEnvImage

CONTAINER_ONLY = "container: docker://quay.io/biocontainers/diamond:2.1.8--h43eeafb_0\n"
CONDA_ONLY = "conda: diamond\n"


@pytest.mark.parametrize("text,runtime,key", [
    (CONTAINER_ONLY, Runtime.MAMBA, "conda"), (CONDA_ONLY, Runtime.DOCKER, "container"),
])
def test_a_missing_key_is_named_with_its_file(text, runtime, key):
    with pytest.raises(AssertionError) as e:
        ResolveEnvImage(text, runtime, "diamond.env")
    assert key in str(e.value) and "diamond.env" in str(e.value)
