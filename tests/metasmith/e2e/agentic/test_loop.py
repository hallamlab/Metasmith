from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

import pytest

from metasmith.coms.cli._main import main
from tests.metasmith.e2e.agentic.drivers.base import IterResult
from tests.metasmith.e2e.agentic.harness.control import control_path, read_control
from tests.metasmith.e2e.agentic.harness.loop import LoopBudgets, LoopOutcome, ralph_loop


def _iter(tokens_in=100, tokens_out=50, **kw) -> IterResult:
    return IterResult(exit_code=0, tokens_in=tokens_in, tokens_out=tokens_out, final_text="",
                      transcript_path=None, duration_s=0.0, **kw)


@dataclass
class StubDriver:
    steps: list[Callable[[Path], None]]
    result: IterResult = field(default_factory=_iter)
    started: int = 0
    stopped: int = 0
    invoked: int = 0

    def start_session(self, env=None) -> None:
        self.started += 1

    def stop_session(self) -> None:
        self.stopped += 1

    def invoke(self, *, sandbox, **_) -> IterResult:
        assert not control_path(sandbox).exists(), "the last iteration's verdict was not cleared"
        step = self.steps[self.invoked]
        self.invoked += 1
        step(sandbox)
        return self.result


def _says(action: str, **fields) -> Callable[[Path], None]:
    return lambda sandbox: control_path(sandbox).write_text(json.dumps({"action": action, **fields}))


def _silent(sandbox: Path) -> None:
    pass


def _garbled(sandbox: Path) -> None:
    control_path(sandbox).write_text("{not json")


def _loop(tmp_path: Path, driver: StubDriver, *, max_iters: int = 5, max_tokens: int = 10_000):
    return ralph_loop(
        driver=driver, prompt="follow the docs", sandbox=tmp_path / "sandbox", log_dir=tmp_path / "logs",
        budgets=LoopBudgets(max_iters=max_iters, max_tokens=max_tokens),
    )


@pytest.mark.parametrize("steps, outcome", [
    ([_says("done")], LoopOutcome.DONE),
    ([_says("continue"), _garbled, _silent, _says("done")], LoopOutcome.DONE),
    ([_silent, _says("give_up", reason="stuck")], LoopOutcome.GAVE_UP),
    ([_says("report_issue", reason="stuck")], LoopOutcome.REPORTED_ISSUE),
    ([_silent] * 5, LoopOutcome.MAX_ITERS),
], ids=["done", "done-after-others", "give-up", "report-issue", "max-iters"])
def test_the_loop_runs_until_a_verdict_or_the_limit(tmp_path, steps, outcome) -> None:
    driver = StubDriver(steps)
    result = _loop(tmp_path, driver)
    assert result.outcome is outcome
    assert result.succeeded == (outcome is LoopOutcome.DONE)
    assert result.iterations == driver.invoked == len(steps)
    assert (driver.started, driver.stopped) == (1, 1)
    assert (tmp_path / "sandbox" / "PROMPT.md").read_text() == "follow the docs"
    if outcome in (LoopOutcome.GAVE_UP, LoopOutcome.REPORTED_ISSUE):
        assert result.terminal_control.reason == "stuck"


def test_the_loop_stops_once_the_tokens_are_spent_cache_included(tmp_path) -> None:
    driver = StubDriver([_silent] * 3, result=_iter(100, 50, tokens_cached=200, tokens_cache_creation=150))
    result = _loop(tmp_path, driver, max_tokens=1_000)
    assert result.outcome is LoopOutcome.OVER_BUDGET
    assert (result.iterations, result.tokens_used) == (2, 1_000)


def test_the_session_is_stopped_when_the_driver_raises(tmp_path) -> None:
    def _explode(sandbox):
        raise RuntimeError("kaboom")

    driver = StubDriver([_explode])
    with pytest.raises(RuntimeError, match="kaboom"):
        _loop(tmp_path, driver)
    assert (driver.started, driver.stopped) == (1, 1)


@pytest.mark.parametrize("text", [None, "{not json", '{"action": "explode"}', '["done"]'],
                         ids=["absent", "not-json", "unknown-action", "not-a-map"])
def test_an_unreadable_verdict_is_no_verdict(tmp_path, text) -> None:
    if text is not None:
        control_path(tmp_path).write_text(text)
    assert read_control(tmp_path) is None


@pytest.mark.parametrize("argv, payload", [
    (["checkpoint", "done", "--key", "k", "--notes", "ok"], {"action": "done", "task_key": "k", "notes": "ok"}),
    (["checkpoint", "give_up", "--reason", "stuck"], {"action": "give_up", "reason": "stuck"}),
    (["report_issue", "--reason", "stuck"], {"action": "report_issue", "reason": "stuck"}),
    (["submit", "--entrypoint", "run.sh"], {"action": "submit", "entrypoint": "run.sh"}),
    (["submit", "--key", "k", "--agent", "smith"], {"action": "submit", "task_key": "k", "agent": "smith"}),
])
def test_the_cli_writes_a_verdict_the_loop_reads(tmp_path, argv, payload) -> None:
    assert main(["--quiet", "e2e", *argv, "--cwd", str(tmp_path)]) == 0
    assert read_control(tmp_path).payload == payload


@pytest.mark.parametrize("argv", [["checkpoint", "done"], ["checkpoint", "give_up"], ["submit"]])
def test_the_cli_refuses_an_incomplete_verdict(tmp_path, argv) -> None:
    with pytest.raises(SystemExit):
        main(["--quiet", "e2e", *argv, "--cwd", str(tmp_path)])
    assert not control_path(tmp_path).exists()
