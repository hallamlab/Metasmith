from __future__ import annotations

import json
import tempfile
from dataclasses import dataclass, replace
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from ..hashing import KeyGenerator
from ..models.libraries import DataInstanceLibrary, DataTypeLibrary
from ..models.paths import is_deferred
from ..models.solver import Endpoint

if TYPE_CHECKING:
    from .templates import Template


@dataclass
class Placeholder:
    path: str
    dtype: str
    parents: list[str]
    # What the template ships for this input, when it does not need a file of the user's.
    content: str|None


def _placeholders(template: Template) -> tuple[list[Placeholder], dict[str, DataTypeLibrary]]:
    lib = template.input_library
    assert isinstance(lib, dict), f"load template [{template.name}] from its spec.yml to give it inputs"
    contents = lib.get("values") or {}
    found = {
        path: Placeholder(
            path=path, dtype=row["type"], parents=[p.split("@", 1)[-1] for p in row.get("parents") or {}],
            content=contents.get(path),
        )
        for path, row in lib["manifest"].items()
    }
    ordered: dict[str, Placeholder] = {}

    def add(p: Placeholder) -> None:
        for q in p.parents:
            if q not in ordered: add(found[q])
        ordered[p.path] = p
    for p in found.values(): add(p)
    return list(ordered.values()), {ns: DataTypeLibrary.Load(Path(p)) for ns, p in (lib.get("types") or {}).items()}


def _needs(template: Template, places: list[Placeholder]) -> str:
    lines = [f"  {p.dtype}" + ("" if p.content is None else "  (has a default)") for p in places]
    return f"template [{template.name}] takes:\n" + "\n".join(sorted(lines))


def _refuse_separate_cases(template: Template, places: list[Placeholder]) -> None:
    names = [p.dtype for p in places]
    repeated = sorted({n for n in names if names.count(n) > 1})
    if repeated or any(c.input_paths is not None for c in template.cases):
        raise ValueError(
            f"template [{template.name}] has several inputs of one type in separate cases,"
            f" so a type does not say which one is meant: {', '.join(repeated)}."
            " Fill it in the GUI, or from Python with one Spec for each case"
        )


def _related(a: Endpoint, b: Endpoint) -> bool:
    return a.IsA(b) or b.IsA(a)


class _Types:
    def __init__(self, loaded: dict[str, DataTypeLibrary]):
        self.loaded = loaded

    def __call__(self, name: str) -> Endpoint|None:
        ns, _, short = name.partition("::")
        lib = self.loaded.get(ns)
        return lib[short] if lib is not None and short in lib else None


def _place(template: Template, dtype: str, places: list[Placeholder], types: _Types) -> Placeholder:
    for p in places:
        if p.dtype == dtype: return p
    mine = types(dtype)
    near = [p for p in places if mine is not None and _related(mine, types(p.dtype))]  # type: ignore
    if len(near) != 1:
        why = "is not an input of" if not near else "could fill more than one input of"
        raise ValueError(f"[{dtype}] {why} this template; {_needs(template, places)}")
    return near[0]


def _fingerprint(*parts) -> str:
    return KeyGenerator.FromStr(json.dumps(parts, default=str), l=12)[1]


# The pool hands back the entry it already holds under a name, so a name has to move whenever the
# file does. Otherwise an edited input would be answered with the results of the old one.
def _file_state(path: Path) -> tuple:
    try:
        s = path.stat()
        return s.st_size, s.st_mtime_ns
    except OSError:
        raise ValueError(f"there is no file at [{path}]") from None


def FillTemplate(
    template: Template, agent, files: dict[str, str|Path]|None = None, values: dict[str, str]|None = None,
    library: DataInstanceLibrary|Path|str|None = None,
) -> Template:
    files, values = dict(files or {}), dict(values or {})
    places, loaded = _placeholders(template)
    _refuse_separate_cases(template, places)
    types = _Types(loaded)
    if library is not None:
        if files or values:
            raise ValueError("give a data library, or files and values, not both")
        return _with_library(template, library, places, types)

    given: dict[str, tuple[str, Path|None, str|None]] = {}
    for dtype, path, text in [*((t, p, None) for t, p in files.items()), *((t, None, v) for t, v in values.items())]:
        p = _place(template, dtype, places, types)
        if p.path in given:
            raise ValueError(f"[{p.dtype}] is given twice")
        given[p.path] = dtype, None if path is None else Path(path), text
    missing = sorted(p.dtype for p in places if p.path not in given and p.content is None)
    if missing:
        raise ValueError(f"no input for {', '.join(f'[{m}]' for m in missing)}; {_needs(template, places)}")

    local = not agent._is_ssh()
    plan: list[tuple[str, Path|None, str|None, str, list[str]]] = []
    names: dict[str, str] = {}
    paths: dict[Path, str] = {}
    for p in places:
        dtype, path, text = given.get(p.path, (p.dtype, None, p.content))
        above = [names[q] for q in p.parents]
        if path is None:
            stem = PurePosixPath(p.path).name if p.content is not None else dtype.split("::")[-1]
            if "." not in stem: stem += types(dtype).GetPreferredFileExtension()  # type: ignore
            name = f"{template.name}/{_fingerprint(dtype, above, text)}/{stem}"
        else:
            path = path.expanduser().resolve() if local else path
            if path in paths:
                raise ValueError(f"[{path}] is given for both [{paths[path]}] and [{dtype}]")
            paths[path] = dtype
            state = _file_state(path) if local else ()
            name = f"{template.name}/{_fingerprint(dtype, above, path, state)}/{path.name}"
        names[p.path] = name
        plan.append((dtype, path, text, name, above))

    # Nothing is imported until every input is accounted for.
    givens = agent.PoolGivens()
    for dtype, path, text, name, above in plan:
        if path is None: givens.Value(name, text, dtype, parents=above)
        else: givens.Add(path, dtype, name=name, parents=above)
    lib = givens.Build(Path(tempfile.mkdtemp(prefix="msm-template-"))/"inputs.xgdb", types=loaded)
    at = dict(zip([p.path for p in places], lib.manifest))
    return _over(template, lib, {q: [at[q]] for q in at})


def _with_library(
    template: Template, library: DataInstanceLibrary|Path|str, places: list[Placeholder], types: _Types,
) -> Template:
    lib = library if isinstance(library, DataInstanceLibrary) else DataInstanceLibrary.Load(Path(library).resolve())
    at: dict[str, list[Path]] = {}
    types.loaded.update({ns: t for ns, t in lib.types.items() if ns not in types.loaded})
    for path, dtype in lib.manifest.items():
        if is_deferred(path): raise ValueError(f"[{dtype}] in [{lib.location}] has no file yet")
        at.setdefault(_place(template, dtype, places, types).path, []).append(path)
    return _over(template, lib, at)


def _over(template: Template, lib: DataInstanceLibrary, at: dict[str, list[Path]]) -> Template:
    return replace(template, cases=[
        replace(
            c, input_library=lib,
            shared_input_paths=[str(x) for s in c.shared_input_paths for x in at.get(str(s), [])],
        )
        for c in template.cases
    ])
