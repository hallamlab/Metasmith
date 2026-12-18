from __future__ import annotations

import json
from pathlib import Path

import pytest

from tests.metasmith.e2e.agentic.drivers import claude
from tests.metasmith.e2e.agentic.drivers._stream import iter_jsonl, parse_claude_stream


def _usage(tokens_in, tokens_out, cached, created) -> dict:
    return {"input_tokens": tokens_in, "output_tokens": tokens_out,
            "cache_read_input_tokens": cached, "cache_creation_input_tokens": created}


def _says(text: str, usage: dict) -> dict:
    return {"type": "assistant", "message": {"content": [{"type": "text", "text": text}], "usage": usage}}


def _parse(tmp_path: Path, events: list[dict]):
    p = tmp_path / "stream.jsonl"
    p.write_text("\n".join(json.dumps(e) for e in events) + "\n")
    return parse_claude_stream(p)


def test_iter_jsonl_skips_what_is_not_an_event(tmp_path: Path) -> None:
    p = tmp_path / "stream.jsonl"
    p.write_text('{"a": 1}\n\nthis is not json\n{"b": 2}\n[1, 2, 3]\n')
    assert list(iter_jsonl(p)) == [{"a": 1}, {"b": 2}]
    assert list(iter_jsonl(tmp_path / "absent.jsonl")) == []


@pytest.mark.parametrize("result_usage, expected", [
    (_usage(110, 60, 11_000, 900), (110, 60, 11_000, 900)),
    (_usage(0, 0, 0, 0), (110, 60, 11_000, 800)),
    (None, (110, 60, 11_000, 800)),
], ids=["result-wins", "zero-result-falls-back", "no-result-usage"])
def test_the_result_usage_wins_over_the_sum_of_the_messages(tmp_path, result_usage, expected) -> None:
    result = {"type": "result", "result": "done"}
    if result_usage:
        result["usage"] = result_usage
    s = _parse(tmp_path, [
        {"type": "system", "subtype": "init"},
        _says("first", _usage(100, 20, 5_000, 800)),
        _says("second", _usage(10, 40, 6_000, 0)),
        result,
    ])
    assert (s.tokens_in, s.tokens_out, s.tokens_cached, s.tokens_cache_creation) == expected
    assert s.final_text == "done"


@pytest.mark.parametrize("usd, expected", [
    (1.25, "1.2500"), (None, None),
])
def test_the_dollar_cap_reaches_the_command(monkeypatch, tmp_path, usd, expected) -> None:
    seen = []
    monkeypatch.setattr(claude, "run_streaming", lambda argv, **_: seen.append(argv) or (0, 0.0))
    claude.ClaudeDriver().invoke(
        prompt="do the thing", sandbox=tmp_path, env={}, log_dir=tmp_path, max_usd_per_iter=usd)
    (argv,) = seen
    assert argv[-1] == "do the thing"
    cap = argv[argv.index("--max-budget-usd") + 1] if "--max-budget-usd" in argv else None
    assert cap == expected
