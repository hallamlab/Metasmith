from __future__ import annotations

import inspect
from pathlib import Path


def _sbatch_source() -> str:
    import metasmith
    pkg = Path(inspect.getfile(metasmith)).parent
    sbatch = pkg / "bin" / "sbatch"
    assert sbatch.exists(), f"sbatch script not found at [{sbatch}]"
    return sbatch.read_text()


def test_sbatch_has_home_root_cwd_branch() -> None:
    src = _sbatch_source()
    assert "AgentPaths.HOME_ROOT" in src, (
        "sbatch must reference AgentPaths.HOME_ROOT in its cwd mapping"
    )
    assert "agent.real_path" in src, (
        "sbatch must reroute HOME_ROOT-relative cwds via agent.real_path"
    )
    assert "elif cwd.is_relative_to(AgentPaths.HOME_ROOT)" in src, (
        "sbatch must have an elif branch for cwd under HOME_ROOT before "
        "the foreign-cwd fallthrough — otherwise /msm_home/... cwds leak "
        "through to the relay (msg #7, fir/siT7Ffuc)"
    )
