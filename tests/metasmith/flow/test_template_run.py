from __future__ import annotations

from pathlib import Path

import pytest

from metasmith.agents import Agent, Spec, Template
from metasmith.coms.cli import main as cli_main
from metasmith.env import Runtime
from metasmith.models import solver_wire
from metasmith.models.libraries import DataInstanceLibrary
from metasmith.models.paths import DEFERRED
from metasmith.models.remote import Source
from metasmith.ops.data import record_library
from metasmith.testing.pool_fixtures import pool_backed

from .conftest import _build_transform_lib, _build_type_lib
from .test_cached_solve import CLEAN, REPORT, TYPES, Runs


@pytest.fixture
def home(tmp_path: Path) -> Path:
    home = tmp_path / "msm_home"
    (home / "lib").mkdir(parents=True)
    Agent(home=Source.FromLocal(home), runtime=Runtime.DOCKER).Save(home / "lib" / "agent.yml")
    return home


@pytest.fixture
def agent(home: Path) -> Agent:
    return Agent.Load(home / "lib" / "agent.yml")


@pytest.fixture
def runs(monkeypatch, tmp_path: Path) -> Runs:
    monkeypatch.setattr(solver_wire, "_REPLIES", solver_wire.OrderedDict())
    return Runs(monkeypatch, tmp_path)


@pytest.fixture
def spec(tmp_path: Path) -> Path:
    # One input that needs a file, one that ships with a default, and lineage between them.
    root = tmp_path / "repo"
    (root / "data_types").mkdir(parents=True)
    types = _build_type_lib(root / "data_types" / "mock.yml", extra=TYPES)
    _build_transform_lib(root / "transforms", types, CLEAN | REPORT, library_name="mock")
    inputs = DataInstanceLibrary(root / "placeholders.xgdb")
    inputs.AddTypeLibrary(types)
    meta = inputs.AddValue("meta.json", '{"sample": "one"}', "mock::sample_metadata")
    inputs.AddItem(DEFERRED, "mock::table", parents=[meta])
    return Template(
        name="t", transform_libraries=[root / "transforms" / "mock"],
        cases=[Spec(input_library=record_library(inputs), sample_type="mock::sample_metadata", target_types=["mock::report"])],
    ).Save(root)


@pytest.fixture
def table(tmp_path: Path) -> Path:
    path = tmp_path / "mine.csv"
    path.write_text("a,b\n")
    return path


def test_a_filled_template_plans_on_the_files_through_the_saved_solve(spec, agent, table, runs):
    Template.Load(spec).Plan()
    runs.calls.clear()
    task = Template.Load(spec).Fill(agent, {"mock::table": table}).Plan()
    assert task.ok and "solve" not in runs.calls, runs.said
    given = {g.dtype_name: g.ResolvePath() for g in task.plan.given}
    assert given["mock::table"] == table
    assert given["mock::sample_metadata"].read_text() == '{"sample": "one"}'

    again = Template.Load(spec).Fill(agent, {"mock::table": table}).Plan()
    assert again.GetKey() == task.GetKey()


def test_an_edited_file_is_a_new_input(spec, agent, table):
    before = Template.Load(spec).Fill(agent, {"mock::table": table}).Plan().GetKey()
    table.write_text("a,b\n1,2\n")
    assert Template.Load(spec).Fill(agent, {"mock::table": table}).Plan().GetKey() != before


def test_a_default_gives_way_to_a_value(spec, agent, table):
    task = Template.Load(spec).Fill(agent, {"mock::table": table}, {"mock::sample_metadata": "two"}).Plan()
    (meta,) = [g for g in task.plan.given if g.dtype_name == "mock::sample_metadata"]
    assert meta.ResolvePath().read_text() == "two"


def test_a_more_specific_type_fills_its_place(spec, agent, table, runs):
    Template.Load(spec).Plan()
    runs.calls.clear()
    task = Template.Load(spec).Fill(agent, {"mock::tagged": table}).Plan()
    assert task.ok and "solve" not in runs.calls, runs.said


@pytest.mark.parametrize("files, values, reason", [
    pytest.param({}, {}, "no input for [mock::table]", id="one is missing"),
    pytest.param({"mock::table": 0, "mock::report": 0}, {}, "[mock::report] is not an input", id="one is unknown"),
    pytest.param({"mock::table": 0}, {"mock::table": "x"}, "[mock::table] is given twice", id="one is repeated"),
    pytest.param({"mock::table": "nowhere.csv"}, {}, "there is no file", id="a file is absent"),
])
def test_inputs_that_do_not_fit_are_refused_before_anything_is_imported(spec, agent, home, table, files, values, reason):
    files = {k: table if v == 0 else v for k, v in files.items()}
    with pytest.raises(ValueError) as e:
        Template.Load(spec).Fill(agent, files, values)
    assert reason in str(e.value)
    assert not (home / "imports").exists() and not list(home.rglob("cache.sqlite"))


def _library(tmp_path: Path, spec: Path, *extra: str) -> Path:
    lib = DataInstanceLibrary(tmp_path / "mine.xgdb")
    lib.AddTypeLibrary(spec.parents[2] / "data_types" / "mock.yml")
    for i in range(3):
        for n in ("meta", "table"): (lib.location / f"{n}_{i}").write_text(str(i))
        meta = lib.AddItem(Path(f"meta_{i}"), "mock::sample_metadata")
        lib.AddItem(Path(f"table_{i}"), "mock::table", parents=[meta])
    for n in extra:
        (lib.location / n).write_text(n)
        lib.AddItem(Path(n), f"mock::{n}")
    pool_backed(lib)
    lib.Save()
    return lib.location


def test_a_data_library_gives_several_samples(spec, agent, tmp_path, runs):
    Template.Load(spec).Plan()
    runs.calls.clear()
    task = Template.Load(spec).Fill(agent, library=_library(tmp_path, spec)).Plan()
    assert task.ok and "solve" not in runs.calls, runs.said
    assert len(task.plan.given) == 6


def test_a_data_library_may_not_carry_an_intermediate(spec, agent, tmp_path):
    with pytest.raises(ValueError, match="mock::clean. is not an input"):
        Template.Load(spec).Fill(agent, library=_library(tmp_path, spec, "clean"))


def test_the_command_runs_a_folder_and_says_where_the_results_are(spec, home, table, monkeypatch, capsys):
    did = []
    monkeypatch.setattr(Agent, "StageWorkflow", lambda self, task, **k: did.append("stage"))
    monkeypatch.setattr(Agent, "RunWorkflow", lambda self, task, **k: did.append(k["params"]))
    ended = {"status": "completed", "task_key": "k", "run_dir": "/r", "tail": ["last line"]}
    monkeypatch.setattr(Agent, "WaitForWorkflow", lambda self, task, **k: dict(ended))
    argv = ["template", "run", str(spec.parent), "--agent-home", str(home), "--params", '{"a": 1}']

    assert cli_main([*argv, "-i", f"mock::table={table}"]) == 0
    assert did == ["stage", {"a": 1}]
    assert str(home) in capsys.readouterr().out
    assert (spec.parent / "cached_solve.yml").exists()

    ended["status"] = "failed"
    with pytest.raises(SystemExit) as e:
        cli_main([*argv, "-i", f"mock::table={table}"])
    assert e.value.code == 1 and "last line" in capsys.readouterr().err

    for bad in ([], ["-i", "postgres://user:hunter2@host"]):
        with pytest.raises(SystemExit) as e:
            cli_main([*argv, *bad])
        assert e.value.code == 2 and "hunter2" not in capsys.readouterr().err


def test_solve_writes_the_file_and_fresh_rewrites_it(spec, runs):
    assert cli_main(["template", "solve", str(spec.parent)]) == 0
    assert runs.searched
    runs.calls.clear()
    assert cli_main(["template", "solve", str(spec.parent)]) == 0
    assert not runs.searched
    solver_wire._REPLIES.clear()
    assert cli_main(["template", "solve", str(spec.parent), "--fresh"]) == 0
    assert runs.searched
