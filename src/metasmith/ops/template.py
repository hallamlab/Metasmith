from __future__ import annotations

from pathlib import Path

from ..agents import Template
from ..agents.templates import CACHE_FILE, DATA_TYPES_DIRNAME, TEMPLATE_FILE, library_index
from ..models.direct_run import _load_agent
from . import workspace as _ws


def standard_library(workspace: str | None = None) -> Path:
    from ..gui.stdlib import current_stdlib

    # Apart from the copy a GUI project keeps in its workspace, because that one
    # may hold edits and this one is replaced whenever the shipped library changes.
    root = _ws.resolve_workspace(workspace) / "template_library"
    root.mkdir(parents=True, exist_ok=True)
    made = current_stdlib(root)
    if "error" in made:
        raise ValueError(made["error"])
    return Path(made["path"])


def load(template: str, library: str | None = None, workspace: str | None = None) -> Template:
    folder = Path(template).expanduser()
    spec = folder if folder.name == TEMPLATE_FILE else folder / TEMPLATE_FILE
    if library is not None:
        root = Path(library).expanduser().resolve()
    elif spec.is_file() and (spec.resolve().parents[2] / DATA_TYPES_DIRNAME).is_dir():
        root = spec.resolve().parents[2]
    else:
        root = standard_library(workspace)
    if not spec.is_file():
        shipped = Template.PathIn(root, template)
        if not shipped.is_file():
            names = sorted(p.parent.name for p in shipped.parents[1].glob(f"*/{TEMPLATE_FILE}"))
            raise ValueError(f"no {TEMPLATE_FILE} in [{folder}], and [{template}] is not a shipped template: {names}")
        spec = shipped
    found = Template.Load(spec, root=root, libraries=library_index(root))
    if found.unresolved:
        raise ValueError(f"[{root}] does not have {', '.join(found.unresolved)}; name the library with --library")
    return found


def solve(template: str, library: str | None = None, fresh: bool = False, workspace: str | None = None) -> dict:
    found = load(template, library, workspace)
    task = found.Solve(fresh=fresh)
    assert found.folder is not None
    return {"template": found.name, "steps": len(task.plan.steps), "cached_solve": str(found.folder / CACHE_FILE)}


def run(
    template: str, agent_home: str | Path | None = None,
    files: dict[str, str] | None = None, values: dict[str, str] | None = None, data: str | None = None,
    library: str | None = None, preset: str | None = None, params: dict | None = None,
    fresh: bool = False, timeout_s: float = float("inf"), workspace: str | None = None,
) -> dict:
    agent = _load_agent(None if agent_home is None else Path(agent_home))
    return load(template, library, workspace).Run(
        agent, files, values, data, preset=preset, params=params, fresh=fresh, timeout_s=timeout_s,
    )
