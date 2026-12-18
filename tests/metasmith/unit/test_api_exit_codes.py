import pytest

import metasmith.coms.api as api_mod
from metasmith.coms.api import Api
from metasmith.models.libraries import ExecutionResult


@pytest.fixture
def _body():
    return {"workspace": "/ws/runs/K", "step_index": "1", "host": "h"}


@pytest.mark.parametrize("success, expected", [(True, 0), (False, 1)])
def test_execute_transform_exit_status_follows_the_result(monkeypatch, _body, success, expected):
    monkeypatch.setattr(
        api_mod, "StageAndRunTransform",
        lambda *a, **k: ExecutionResult(success),
    )
    with pytest.raises(SystemExit) as e:
        Api().execute_transform(_body)
    assert e.value.code == expected
