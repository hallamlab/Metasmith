from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path

from tests.metasmith.e2e.agentic.drivers.base import AgentDriver, IterResult

from .control import Control, clear_control, read_control


class LoopOutcome(Enum):
    DONE = "done"
    GAVE_UP = "gave_up"
    REPORTED_ISSUE = "reported_issue"
    OVER_BUDGET = "over_budget"
    MAX_ITERS = "max_iters"


VERDICTS = {
    "done": LoopOutcome.DONE,
    "give_up": LoopOutcome.GAVE_UP,
    "report_issue": LoopOutcome.REPORTED_ISSUE,
}


@dataclass
class LoopBudgets:
    max_iters: int = 20
    max_tokens: int = 2_000_000
    max_usd_per_iter: float | None = None


@dataclass
class LoopResult:
    outcome: LoopOutcome
    iterations: int
    tokens_used: int
    terminal_control: Control | None
    iter_results: list[IterResult] = field(default_factory=list)

    @property
    def succeeded(self) -> bool:
        return self.outcome is LoopOutcome.DONE


def ralph_loop(
    *,
    driver: AgentDriver,
    prompt: str,
    sandbox: Path,
    budgets: LoopBudgets,
    log_dir: Path,
    env: dict[str, str] | None = None,
) -> LoopResult:
    sandbox.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)
    (sandbox / "PROMPT.md").write_text(prompt)
    clear_control(sandbox)

    used = 0
    iter_results: list[IterResult] = []
    env = dict(env or {})

    driver.start_session(env=env)
    try:
        for i in range(budgets.max_iters):
            iter_log = log_dir / f"iter-{i:03d}"
            iter_log.mkdir(parents=True, exist_ok=True)

            result = driver.invoke(
                prompt=prompt,
                sandbox=sandbox,
                env=env,
                max_usd_per_iter=budgets.max_usd_per_iter,
                log_dir=iter_log,
            )
            iter_results.append(result)
            used += result.tokens_total

            control = read_control(sandbox)
            outcome = VERDICTS.get(control.action) if control else None
            if outcome is None and used >= budgets.max_tokens:
                outcome = LoopOutcome.OVER_BUDGET
            if outcome is not None:
                return LoopResult(outcome, i + 1, used, control, iter_results)

            clear_control(sandbox)

        return LoopResult(LoopOutcome.MAX_ITERS, budgets.max_iters, used, None, iter_results)
    finally:
        driver.stop_session()
