from __future__ import annotations

import os
from pathlib import Path

from ..agents import Agent
from ..bootstrap import ExecuteStep
from ..coms.terminals import LiveShell
from ..constants import AgentPaths
from ..logging import Log
from ..models.libraries import (
    DataInstance,
    DataInstanceLibrary,
    ExecutionResult,
    TransformInstance,
    TransformInstanceLibrary,
)
from ..models.lineage import LinPayload
from ..models.solver import Dependency, Endpoint
from ..models.variadic import SetToken
from ..models.workflow import WorkflowStep
from ..models.workflow.payload import build_entry, given_index


def _load_agent(agent_home: Path | None) -> Agent:
    # The agent is the only source of the runtime, so there is nothing sensible
    # to invent when none is deployed. Same call the nextflow path makes.
    if agent_home is None:
        env_home = os.environ.get("AGENT_HOME")
        if not env_home:
            raise ValueError(
                "no agent: pass --agent-home, or set AGENT_HOME. "
                "Deploy one first -- a transform runs on an agent's runtime."
            )
        agent_home = Path(env_home)
    definition = AgentPaths.to_definition(root=agent_home.resolve())
    if not definition.exists():
        raise ValueError(
            f"[{agent_home}] is not a deployed agent: no [{definition}]."
        )
    return Agent.Load(definition)


def _resolve_transform(
    transform: Path,
) -> tuple[TransformInstanceLibrary, TransformInstance]:
    transform = Path(transform).resolve()
    if not transform.exists():
        raise ValueError(f"no transform at [{transform}]")
    lib = TransformInstanceLibrary.ResolveParentLibrary(transform)
    relative = transform.relative_to(Path(lib.location).resolve())
    inst = lib.GetTransform(relative)
    assert inst is not None, f"[{relative}] did not load from [{lib.location}]"
    return lib, inst


def _load_data_library(
    data_library: Path | str | DataInstanceLibrary,
) -> DataInstanceLibrary:
    if isinstance(data_library, DataInstanceLibrary):
        return data_library
    location = Path(data_library)
    if not location.exists():
        raise ValueError(f"no data instance library at [{location}]")
    try:
        return DataInstanceLibrary.Load(location.resolve())
    except AssertionError as e:
        raise ValueError(f"[{location}] did not load as a data library: {e}")


_ITEMS_SHOWN = 20


def _resolve_item(lib: DataInstanceLibrary, item: str | Path) -> Path:
    # Items are named by their key in the library's manifest. An absolute path
    # that lands inside the library is accepted as the same name; anything else
    # is a filesystem path, which this command deliberately does not take.
    p = Path(item)
    if p in lib.manifest:
        return p
    if p.is_absolute():
        try:
            rel = p.relative_to(lib.location)
        except ValueError:
            rel = None
        if rel is not None and rel in lib.manifest:
            return rel

    known = sorted(str(k) for k in lib.manifest)
    shown = known[:_ITEMS_SHOWN]
    if len(known) > _ITEMS_SHOWN:
        shown.append(f"... and {len(known) - _ITEMS_SHOWN} more")
    outside = p.is_absolute() or os.sep in str(item)
    lead = (
        f"[{item}] is a filesystem path, and inputs name items in the data "
        f"library [{lib.location}]"
        if outside else
        f"[{item}] is not an item in [{lib.location}]"
    )
    raise ValueError(
        f"{lead}. Data enters by import and is bound by the name it was "
        f"imported under:\n"
        f"  metasmith data import <path> --dtype <NS::TYPE> --name <name> "
        f"--agent-home <home>\n"
        f"then build the library from that entry. items are: {shown}"
    )


def _bind_inputs(
    data_lib: DataInstanceLibrary,
    inst: TransformInstance,
    inputs: list[tuple[str, str | Path]],
) -> tuple[TransformInstance, dict[Dependency, list[DataInstance]]]:
    bindable = inst.BindableNames()

    grouped: dict[str, list[Path]] = {}
    order: list[str] = []
    for name, item in inputs:
        if name not in grouped:
            grouped[name] = []
            order.append(name)
        grouped[name].append(item)

    for name in order:
        if name in bindable:
            continue
        if name in inst._ambiguous_dep_names:
            raise ValueError(
                f"[{name}] shares its requirement with another name in [{inst.name}], "
                "so the two cannot be told apart. Give the slots distinguishable types."
            )
        if name in inst._dep_names:
            raise ValueError(
                f"[{name}] is produced by [{inst.name}], not required by it. "
                f"inputs are: {bindable}"
            )
        raise ValueError(
            f"[{inst.name}] has no input named [{name}]. inputs are: {bindable}"
        )

    dep_map: dict[Dependency, list[DataInstance]] = {}
    for name in order:
        dep = inst._dep_names[name]
        # The item's own type and recorded parents come with it. Nothing here
        # checks either against the slot -- the library's declaration is the
        # statement of what the file is, and that is by design.
        dep_map[dep] = [
            data_lib.Get(_resolve_item(data_lib, item)) for item in grouped[name]
        ]

    unbound = [n for n in bindable if n not in grouped]
    if unbound:
        raise ValueError(
            f"[{inst.name}] requires inputs that were not given: {unbound}"
        )
    if not inst.model.variadics:
        return inst, dep_map
    # The items given to each variadic name are its member set, one member per type.
    sets: list[dict[frozenset[str], list[DataInstance]]] = []
    for v in inst.model.variadics:
        by_type: dict[frozenset[str], list[DataInstance]] = {}
        for x in dep_map.pop(v):
            by_type.setdefault(frozenset(x.dtype.properties), []).append(x)
        sets.append(by_type)
    inst = inst.Specialized([[xs[0].dtype for xs in s.values()] for s in sets], SetToken([xs[0].dtype_name for xs in s.values()] for s in sets))
    dep_map = {inst.remap[d]: xs for d, xs in dep_map.items()}
    for by_type, slots in zip(sets, inst.model.members):
        for slot in slots:
            dep_map[slot] = by_type[frozenset(slot.properties)]
    return inst, dep_map


def _build_lineage(dep_map: dict[Dependency, list[DataInstance]], requires: list[Dependency]) -> dict:
    given_by_path = {
        inst.ResolvePath(): inst
        for insts in dep_map.values()
        for inst in insts
    }
    entry = build_entry([
        (
            dep_map[dep][0].dtype.key if dep_map[dep] else dep.key,
            [
                (inst.ResolvePath(), given_index(inst, given_by_path))
                for inst in dep_map[dep]
            ],
        )
        for dep in requires
    ])
    # Every routed member carries KEY: the orchestrator stamps it before submission
    # and `member_token` refuses an entry without one, so an output name cannot be
    # minted here without it. A direct run has no orchestrator and no cache, so "-"
    # is the honest value -- the same one an unkeyable member gets, which names
    # products from the lineage index instead. `testing/transform_harness.py` does
    # the same for the same reason.
    entry[LinPayload.KEY_KEY] = "-"

    # Provenance per item, so `SourceOf` can answer at all. Recorded ancestry wins
    # whenever there is any: `given_index` carries the one hop of parents the data
    # library knows about, which is a statement about these particular files rather
    # than an inference from them being in the same run.
    #
    # The union is the fallback for a library that records no parents at all. A direct
    # run IS one coherent sample by construction, so with nothing recorded every other
    # input is the honest answer, and it is the difference between a collecting
    # transform being runnable outside Nextflow and not.
    #
    # The choice is made once for the whole entry, never per item. A root item has a
    # one-key index by definition, so falling back on it individually would hand every
    # root the union while its descendants kept the real ancestry -- and two roots each
    # claiming to be every descendant's parent is exactly the AmbiguousProvenance the
    # recorded ancestry exists to avoid.
    indices = {
        inst.ResolvePath(): given_index(inst, given_by_path)
        for insts in dep_map.values() for inst in insts
    }
    recorded = any(len(ix) > 1 for ix in indices.values())
    union = {
        k: v for k, v in entry.items()
        if k not in (LinPayload.FILES_KEY, LinPayload.PROV_KEY, LinPayload.KEY_KEY)
    }
    entry[LinPayload.PROV_KEY] = [
        [
            indices[inst.ResolvePath()] if recorded else dict(union)
            for inst in dep_map[dep]
        ]
        for dep in requires
    ]
    return entry


# The channel a slot's provenance is filed under. In a compiled workflow this is the
# Nextflow channel name and the compiler writes it into the step meta as `slk`; a direct
# run has no compiler, so the same role falls to the dtype key -- which is exactly what
# `_build_lineage` files each slot's index under, so the two sides agree by construction.
# Without it `context.SourceOf` raises, and every collecting transform that recovers a
# sample label from its inputs is unrunnable outside Nextflow.
def _build_slot_channels(
    dep_map: dict[Dependency, list[DataInstance]], requires: list[Dependency]
) -> dict[str, str]:
    return {
        dep.key: (dep_map[dep][0].dtype.key if dep_map.get(dep) else dep.key)
        for dep in requires
    }


def _build_dep2output(inst: TransformInstance) -> list[dict[Dependency, Endpoint]]:
    out: list[dict[Dependency, Endpoint]] = []
    for group in inst.model.produces:
        g: dict[Dependency, Endpoint] = {}
        for dep in group:
            g[dep] = Endpoint(properties=set(dep.properties))
        out.append(g)
    return out


def RunTransform(
    transform: Path,
    data_library: Path | str | DataInstanceLibrary,
    inputs: list[tuple[str, str | Path]],
    work_dir: Path | None = None,
    agent_home: Path | None = None,
    cpus: int = 1,
    memory: int = 1,
    attempt: int = 1,
) -> ExecutionResult:
    work_dir = (work_dir or Path.cwd()).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)

    agent = _load_agent(agent_home)
    lib, inst = _resolve_transform(transform)
    data_lib = _load_data_library(data_library)

    inst, dep_map = _bind_inputs(data_lib, inst, inputs)
    for group in inst.model.produces:
        for dep in group:
            dep_map.setdefault(dep, [])
    step = WorkflowStep(
        order=1,
        dependency_map=dep_map,
        transform=inst,
        transform_library=lib,
    )

    requires = list(inst.model.requires)
    lineage = _build_lineage(dep_map, requires)
    slot_channels = _build_slot_channels(dep_map, requires)
    input_by_dep = dict(dep_map)
    dep2output = _build_dep2output(inst)

    original_cwd = Path.cwd()
    Log.Info(f"direct-run [{inst.name}] in [{work_dir}]")
    (work_dir / "_metasmith").mkdir(parents=True, exist_ok=True)
    os.chdir(work_dir)
    try:
        with LiveShell() as shell:
            shell.RegisterOnOut(Log.Info)
            shell.RegisterOnErr(Log.Error)
            return ExecuteStep(
                step=step,
                agent=agent,
                shell=shell,
                external_cwd=work_dir,
                task_key=work_dir.name,
                lineages=[lineage],
                input_by_dep=input_by_dep,
                dep2output=dep2output,
                # Nextflow would hand these down from the transform's Resources();
                # here they are the caller's to state, because the caller is the
                # only thing that knows what machine this is. The defaults are the
                # smallest legal machine rather than a useful one, so a transform
                # that sizes work off params has to be told, and `memory` is a
                # count of gigabytes to match the codegen side.
                params={"cpus": cpus, "memory": memory, "attempt": attempt},
                # direct-run is host-local: no bootstrap container, nothing bound
                # at /ws. Without this every containerized transform reports
                # success=False despite having produced its outputs, because the
                # standard `output.local.exists()` idiom checks a /ws path that
                # only exists inside the nextflow bootstrap container.
                host_local=True,
                slot_channels=slot_channels,
            )
    finally:
        os.chdir(original_cwd)
