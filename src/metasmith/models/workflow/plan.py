from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Mapping, Sequence

import yaml

from ...hashing import KeyGenerator
from ...logging import Log
from ..dag_renderer import DagMode, DagRenderer, Label, LabelMode, NodeKind
from ..paths import is_deferred
from ..libraries import (
    DataInstance, DataInstanceLibrary, DataInstanceLibraryView,
    TransformInstance, TransformInstanceLibrary, TransformInstanceLibraryView,
)
from ..solve_cache import SolveCache
from ..solver_backend import SEARCH_BUDGET
from ..variadic import SpecializeCases
from ..solver import (
    Application, Dependency, Endpoint, Transform, solve_by_mcts,
    Solution as SolverResult,
)
from .diagnostics import PlanHint, _diagnose_plan_failure
from .steps import WorkflowStep, WorkflowTarget


class GivenNotImportedError(ValueError):
    """A given's identity was minted here rather than read from a record."""


# A given's identity has to be a record, not something this process worked out.
# `leaf_id` folds the absolute path and the mtime of a large file this process
# can see, so it moves when the file is touched, and it is invented outright
# when the path belongs to another host -- which is every input of a run driven
# from a workstation. `_mint_leaf_id` marks what it invented, `Pack` does not
# carry the mark, and so the question "did somebody register this here, or did
# it come from somewhere that already knew?" survives exactly one process.
#
# A deferred path is exempt. There is nothing at it yet, so there is nothing to
# import, and its id is its own name rather than a reading of a filesystem.
# `StageWorkflow.RefuseIfDeferred` is what catches one that never got a source.
_OFFENDERS_SHOWN = 20

_NOT_IMPORTED = """\
a plan's givens are references to data a pool already holds, and {n} of these {is_} not:
{items}
Import each one on the agent that will run the plan, then reference it by name:

  metasmith data import <path> --dtype <NS::TYPE> --name <name> --agent-home <home>
  given = agent.GivenLibrary(["<name>", ...], location=<dir>)

Registering a path here mints an identity from the filesystem this process can
see. It moves when the file is touched, and it is invented outright when the
path lives on another host -- which is why the plan key moved on every
submission and why -resume found nothing. An import assigns an identity once
and the pool records it, so referencing one costs nothing and never moves."""


def _was_minted_here(inst: DataInstance) -> bool:
    lib = inst.parent_lib
    meta = getattr(lib, "instance_meta", {}).get(inst.path)
    return bool(meta and meta.get("minted"))


def _refuse_unminted_givens(instances: list[DataInstance]) -> None:
    """Refuse a given this process registered instead of referencing.

    Scoped to the given path on purpose. A transform registers its own
    products and its deferred slots in its own library, and those are mints by
    construction -- they are outputs, not givens, and nothing here sees them.
    """
    offenders: list[DataInstance] = []
    seen: set[str] = set()
    for inst in instances:
        if is_deferred(inst.path) or not _was_minted_here(inst):
            continue
        # One path can carry several endpoints, and each is its own instance.
        # The caller has one thing to fix, so name it once.
        if inst.instance_id in seen:
            continue
        seen.add(inst.instance_id)
        offenders.append(inst)
    if not offenders:
        return
    shown = [
        f"  [{inst.ResolvePath()}] as [{inst.dtype_name}]"
        for inst in offenders[:_OFFENDERS_SHOWN]
    ]
    if len(offenders) > _OFFENDERS_SHOWN:
        shown.append(f"  ... and {len(offenders) - _OFFENDERS_SHOWN} more")
    raise GivenNotImportedError(_NOT_IMPORTED.format(
        n=len(offenders),
        is_="is" if len(offenders) == 1 else "are",
        items="\n".join(shown),
    ))


@dataclass
class Case:
    name: str
    # One list of library views per sample, every sample of the same shape.
    given: list[list[DataInstanceLibraryView]]
    # Requirements only, no products.
    target: Transform
    target_names: list[str]|None = None
    # Target slot -> the member types that fill its variadic requirement.
    sets: dict[Dependency, list[list[Endpoint]]] = field(default_factory=dict)

    @classmethod
    def ByShape(
        cls, given: list[list[DataInstanceLibraryView]], target: Transform,
        target_names: list[str]|None = None, sets: dict|None = None, name: str = "case",
    ) -> list[Case]:
        shapes: dict[frozenset, list[list[DataInstanceLibraryView]]] = {}
        labels: dict[frozenset, str] = {}
        view_cache: dict[int, tuple[set[Endpoint], set[str]]] = {}
        for sample in given:
            eps: set[Endpoint] = set()
            names: set[str] = set()
            for view in sample:
                if id(view) not in view_cache:
                    found = list(view.Iterate())
                    view_cache[id(view)] = {ep for _, _, ep in found}, {n for _, n, _ in found}
                v_eps, v_names = view_cache[id(view)]
                eps |= v_eps
                names |= v_names
            shapes.setdefault(frozenset(eps), []).append(sample)
            labels.setdefault(frozenset(eps), "+".join(sorted(names)))
        if len(shapes) <= 1:
            return [cls(name=name, given=list(given), target=target, target_names=target_names, sets=dict(sets or {}))]
        out: list[Case] = []
        seen: dict[str, int] = {}
        for shape, samples in shapes.items():
            label = labels[shape]
            seen[label] = seen.get(label, 0) + 1
            out.append(cls(
                name=label if seen[label] == 1 else f"{label}#{seen[label]}",
                given=samples, target=target, target_names=target_names, sets=dict(sets or {}),
            ))
        return out


def _check_cases(cases: list[Case]) -> None:
    if not cases:
        raise ValueError("a plan needs at least one case")
    names = [c.name for c in cases]
    if len(set(names)) != len(names):
        raise ValueError(f"case names must be unique: {names}")
    for c in cases:
        if any(len(g) > 0 for g in c.target.produces):
            raise ValueError(f"case [{c.name}]: a target has requirements and no outputs")
        if c.target_names is not None and len(c.target_names) != len(c.target.requires):
            raise ValueError(f"case [{c.name}]: {len(c.target_names)} target names for {len(c.target.requires)} requirements")


def _target_names(case: Case, transforms: list[TransformInstanceLibrary|TransformInstanceLibraryView]) -> list[str]:
    if case.target_names is not None:
        return list(case.target_names)
    names = []
    for d in case.target.requires:
        e = Endpoint(d.properties)
        name = next((n for n in (_try_name(t, e) for t in transforms) if n), None)
        names.append(name or "+".join(sorted(d.properties)))
    return names


def _try_name(lib, e: Endpoint) -> str|None:
    try:
        return lib.GetName(e)
    except (AssertionError, KeyError):
        return None


class _MixedCase(ValueError):
    def __init__(self, case: int, label: str):
        super().__init__(case, label)
        self.case, self.label = case, label


@dataclass
class CaseIndex:
    group_case: list[int] = field(default_factory=list)
    group_label: list[str] = field(default_factory=list)
    inst_cases: dict[str, set[int]] = field(default_factory=dict)

    def samples_of(self, cases: set[int]) -> list[str]:
        return [lbl for c, lbl in zip(self.group_case, self.group_label) if c in cases]


def CollectSolverInputs(
    given: list[list[DataInstanceLibraryView]],
    transforms: list[TransformInstanceLibrary|TransformInstanceLibraryView],
    group_cases: list[int]|None = None,
) -> tuple[
    dict[Endpoint, list[DataInstance]],
    list[set[Endpoint]],
    dict[Transform, TransformInstance],
    dict[TransformInstance, TransformInstanceLibrary],
    CaseIndex,
]:
    # Without `group_cases` a case is a distinct given shape. With it, each
    # sample belongs to the declared case it names, every sample of a case must
    # share one shape, and the returned endpoint sets are indexed by case.
    given_map: dict[Endpoint, list[DataInstance]] = {}
    _key2inst: dict[tuple, DataInstance] = {}
    _view_eps_cache: dict[int, set[Endpoint]] = {}
    _view_keys_cache: dict[int, list[tuple]] = {}
    given_endpoints: list[set[Endpoint]] = []
    if group_cases is not None:
        given_endpoints = [None]*(max(group_cases)+1)  # type: ignore
    _seen_group_keys: dict[tuple, tuple[set[Endpoint], list[tuple], str]] = {}
    cases = CaseIndex()
    for gi, group in enumerate(given):
        group_key = tuple((id(lib._original), lib._mask_key) for lib in group)
        if group_key not in _seen_group_keys:
            eps = set()
            group_keys: list[tuple] = []
            for lib in group:
                view_id = id(lib)
                if view_id in _view_eps_cache:
                    eps.update(_view_eps_cache[view_id])
                    group_keys += _view_keys_cache[view_id]
                    continue
                lib_eps = set()
                lib_keys = []
                for path, ep_name, ep in lib.Iterate():
                    dedup_key = (path, ep)
                    if dedup_key not in _key2inst:
                        inst = DataInstance(
                            path=path,
                            dtype=ep,
                            dtype_name=ep_name,
                            parent_lib=lib._original,
                        )
                        _key2inst[dedup_key] = inst
                        given_map.setdefault(ep, []).append(inst)
                    lib_eps.add(ep)
                    lib_keys.append(dedup_key)
                _view_eps_cache[view_id] = lib_eps
                _view_keys_cache[view_id] = lib_keys
                eps.update(lib_eps)
                group_keys += lib_keys
            label = ", ".join(sorted({str(path) for path, _ in group_keys}))
            _seen_group_keys[group_key] = eps, group_keys, label
        eps, group_keys, label = _seen_group_keys[group_key]
        if group_cases is None:
            case = next((i for i, g in enumerate(given_endpoints) if g==eps), None)
            if case is None:
                given_endpoints.append(eps)
                case = len(given_endpoints)-1
        else:
            case = group_cases[gi]
            if given_endpoints[case] is None:
                given_endpoints[case] = eps
            elif given_endpoints[case] != eps:
                raise _MixedCase(case, label)
        cases.group_case.append(case)
        cases.group_label.append(label)
        for k in group_keys:
            cases.inst_cases.setdefault(_key2inst[k].instance_id, set()).add(case)

    _refuse_unminted_givens(
        [inst for insts in given_map.values() for inst in insts]
    )

    transform2inst: dict[Transform, TransformInstance] = {}
    inst2trlib: dict[TransformInstance, TransformInstanceLibrary] = {}
    for trlib in transforms:
        base = trlib._original if isinstance(trlib, TransformInstanceLibraryView) else trlib
        for path, tr in trlib.IterateTransforms():
            model = tr.model
            if model in transform2inst:
                Log.Warn(f"transform [{model}] of [{trlib}] is masked")
                continue
            transform2inst[model] = tr
            inst2trlib[tr] = base
    return given_map, given_endpoints, transform2inst, inst2trlib, cases


def _dedupe_instances(instances: list[DataInstance]):
    out = []
    seen: dict[str, DataInstance] = {}
    for inst in instances:
        if inst.instance_id in seen:
            existing = seen[inst.instance_id]
            for p_path, p_list in inst.parent_lib.parents.items():
                if p_path not in existing.parent_lib.parents:
                    existing.parent_lib.parents[p_path] = list(p_list)
                else:
                    existing_keys = {f"{x.library_key}/{x.path}" for x in existing.parent_lib.parents[p_path]}
                    existing.parent_lib.parents[p_path].extend(
                        p for p in p_list if f"{p.library_key}/{p.path}" not in existing_keys
                    )
            continue
        seen[inst.instance_id] = inst
        out.append(inst)
    return out


def _absorb_givens(
    given_map: dict[Endpoint, list[DataInstance]], given_step: Application,
    merged_endpoints: dict[Endpoint, set[Endpoint]],
) -> None:
    for pgroup in given_step.produced:
        for d in pgroup:
            e = pgroup[d]
            if e in given_map:
                current = set(given_map[e])
                given_map[e] += [x for x in given_map.get(d, []) if x not in current] # type: ignore
            else:
                for ge in list(given_map):
                    if not e.properties==ge.properties: continue
                    given_map[e] = given_map[ge]
                    break

    for e, me in merged_endpoints.items():
        if len(me)<2: continue
        if e not in given_map: continue
        pool = list(given_map[e])
        for x in me:
            if x==e: continue
            pool += given_map.get(x, [])
        given_map[e] = _dedupe_instances([
            inst if inst.dtype.key==e.key else inst.WithDType(e)
            for inst in pool
        ])


@dataclass
class WorkflowPlan:
    given: list[DataInstance]
    targets: list[WorkflowTarget]
    steps: list[WorkflowStep]
    _solver_result: SolverResult|None=None
    _archetype_translation: dict[DataInstance, DataInstance]|None = None
    dropped_targets: list[str] = field(default_factory=list)
    dropped_samples: list[str] = field(default_factory=list)
    hints: list[PlanHint] = field(default_factory=list)
    # A run keeps and publishes its targets and nothing else: a product no
    # target names is deleted from the cache and the work dir once every step
    # reading it has succeeded. On, nothing is deleted and every product is
    # published, for debugging. Saved before the rename as `publish_intermediates`.
    keep_intermediates: bool = False
    # Each solve behind the plan as (label, (given, transforms, target), result): one for
    # a single case, one per case and fork outcome for a merged plan.
    _solver_cases: list[tuple[str, tuple, SolverResult]] = field(default_factory=list)
    # The case names, in declared order. Beyond one case a plan also records the
    # stream each produced or given endpoint posts to, and each given instance's
    # cases, which seed the runtime case tags.
    cases: list[str] = field(default_factory=list)
    streams: dict[str, str] = field(default_factory=dict)
    given_cases: dict[str, list[str]] = field(default_factory=dict)
    # A setup run's plan (`setup.setup_subplan`). It publishes under references/ and envs/.
    setup: bool = False

    def __post_init__(self):
        self._update_hash()

    def _update_hash(self):
        steps = [step.transform.model.key for step in self.steps]
        given_ids = sorted(inst.instance_id for inst in self.given)
        self._hash, self._key = KeyGenerator.FromStr("".join(steps) + "".join(given_ids), l=8)

    def __hash__(self) -> int:
        return self._hash
    
    def __len__(self):
        return len(self.steps)

    def Pack(self):
        dtypes: dict[str, tuple[str, Endpoint]] = {}
        for inst in self.given:
            dtypes[inst.dtype.key] = inst.dtype_name, inst.dtype
        for target in self.targets:
            inst = target.instance
            dtypes[inst.dtype.key] = inst.dtype_name, inst.dtype
        for step in self.steps:
            for inst in step.uses:
                dtypes[inst.dtype.key] = inst.dtype_name, inst.dtype
            for g in step.produces:
                for inst in g:
                    dtypes[inst.dtype.key] = inst.dtype_name, inst.dtype

        def _pack_type(name: str, e: Endpoint):
            d = e.Pack()
            to_add: list[tuple[str, str, Endpoint]] = []
            if len(e.parents)>0:
                d["parents"] = [p.key for p in e.parents]
                for p in e.parents:
                    if p.key in dtypes: continue
                    _n, _e = f"parent_{p.key}", p
                    dtypes[p.key] = _n, _e # type: ignore # p is Node
                    to_add.append((p.key, _n, _e)) # type: ignore # p is Node
            d["name"] = name
            return d, to_add
        
        packed_types: dict[str, dict] = {}
        todo = [(k, n, e) for k, (n, e) in dtypes.items()]
        while len(todo)>0:
            k, n, e = todo.pop()
            t, to_add = _pack_type(n, e)
            packed_types[k] = t
            for _k, _n, _e in to_add:
                todo.append((_k, _n, _e))

        packed = dict(
            types=packed_types,
            given=[inst.Pack() for inst in self.given],
            targets=[inst.Pack() for inst in self.targets],
            steps=[step.Pack() for step in self.steps],
            keep_intermediates=self.keep_intermediates,
        )
        if self.streams:
            packed.update(streams=dict(self.streams))
        if self.setup:
            packed.update(setup=True)
        if self.multi_case:
            packed.update(cases=list(self.cases), given_cases=dict(self.given_cases))
        else:
            for x in packed["steps"]: x.pop("cases", None)
            for x in packed["targets"]: x.pop("case", None)
        return packed

    @property
    def multi_case(self) -> bool:
        return len(self.cases) > 1

    def Save(self, path: Path):
        with open(path, "w") as f:
            yaml.dump(self.Pack(), f)

    @classmethod
    def Unpack(cls, raw: dict, libraries: dict[str, DataInstanceLibrary]):
        all_types: dict[str, Endpoint] = {}
        while len(all_types) < len(raw["types"]):
            changed = False
            for k, v in raw["types"].items():
                if k in all_types: continue
                parent_keys = v.get("parents", [])
                if any(p not in all_types for p in parent_keys): continue
                parents = {all_types[p] for p in parent_keys}
                proto = Endpoint.Unpack(dict(properties=v["properties"]))
                all_types[k] = Endpoint(properties=proto.properties, parents=parents)
                changed = True
            if not changed: break

        def _unpack_given(raw: dict):
            inst = DataInstance.Unpack(raw, libraries)
            inst.dtype = all_types[raw["type_id"]]
            inst.RecalculateKey()
            if "instance_id" in raw:
                inst.instance_id = raw["instance_id"]
                inst._key = inst.instance_id
                inst._hash, _ = KeyGenerator.FromStr(inst.instance_id, l=10)
            return inst

        def _unpack_step(raw: dict):
            step = WorkflowStep.Unpack(raw, libraries)
            def _iter():
                if "instances" in raw and step._raw_instances is not None:
                    for k, r in raw["instances"].items():
                        if k not in step._raw_instances:
                            continue
                        yield step._raw_instances[k], r
                    return
                for inst, r in zip(step.uses, raw.get("uses", [])):
                    yield inst, r
                for g, rg in zip(step.produces, raw.get("produces", [])):
                    for inst, r in zip(g, rg):
                        yield inst, r
            for inst, r in _iter():
                inst.dtype = all_types[r["type_id"]]
                inst.RecalculateKey()
                if "instance_id" in r:
                    inst.instance_id = r["instance_id"]
                    inst._key = inst.instance_id
                    inst._hash, _ = KeyGenerator.FromStr(inst.instance_id, l=10)
            step._resolve_dependency_map()
            return step

        given=[_unpack_given(d) for d in raw["given"]]
        given_map = {inst._key: inst for inst in given}
        steps = [_unpack_step(d) for d in raw["steps"]]
        step_map = {step.order: step for step in steps}

        def _unpack_target(raw: dict):
            target = WorkflowTarget.Unpack(raw, libraries, given_map, step_map)
            target.instance.dtype = all_types[raw["instance"]["type_id"]]
            return target

        return cls(
            given=given,
            targets=[_unpack_target(d) for d in raw["targets"]],
            steps=steps,
            keep_intermediates=raw.get("keep_intermediates", raw.get("publish_intermediates", False)),
            cases=list(raw.get("cases", [])),
            streams=dict(raw.get("streams", {})),
            given_cases=dict(raw.get("given_cases", {})),
            setup=raw.get("setup", False),
        )

    @classmethod
    def Generate(
        cls,
        cases: list[Case],
        transforms: list[TransformInstanceLibrary|TransformInstanceLibraryView],
        max_iter: int=SEARCH_BUDGET, max_refine: int|None=None, seed: int=42,
        cache: SolveCache|None=None,
    ):
        _check_cases(cases)
        if len(cases) > 1:
            from .case_merge import PlanCases
            return PlanCases(
                cls, cases, transforms, max_iter=max_iter, max_refine=max_refine, seed=seed, cache=cache,
            )

        (case,) = cases
        given = case.given
        target_model = case.target
        target_names = _target_names(case, transforms)
        given_map, given_endpoints, transform2inst, inst2trlib, _ = CollectSolverInputs(
            given, transforms,
        )
        if len(given_endpoints) > 1:
            raise ValueError(
                f"case [{case.name}] holds samples of [{len(given_endpoints)}] shapes; "
                "split them with Case.ByShape"
            )
        (models,) = SpecializeCases([case.sets], [target_model], transform2inst, inst2trlib)
        if cache is not None:
            cache.Name(transform2inst, inst2trlib)

        _pl1 = "" if len(given)==1 else "s"
        Log.Info(f"solving plan for [{len(given)}] sample{_pl1} as [1] unique case")

        result = solve_by_mcts(
            given=given_endpoints,
            target=target_model,
            transforms=models,
            max_iter=max_iter,
            max_refine=max_refine,
            seed=seed,
            cache=cache,
        )
        if any(a.used and len(a.transform.produces) > 1 for a in result.dependency_plan):
            from .case_merge import PlanCases
            return PlanCases(
                cls, cases, transforms, max_iter=max_iter, max_refine=max_refine, seed=seed, cache=cache,
            )
        plan = cls._Assemble(
            result=result, inst2trlib=inst2trlib,
            solver_case=(case.name, (given_endpoints, models, target_model)),
            given_map=given_map, transform2inst=transform2inst,
            transforms=transforms, target_names=target_names, target_model=target_model,
        )
        plan.cases = [case.name]
        for step in plan.steps:
            step.cases = [case.name]
        for t in plan.targets:
            t.case = case.name
        return plan

    @classmethod
    def _Refuse(
        cls, result, failed: dict[int, list[str]], cases: CaseIndex,
        solver_case: tuple[str, tuple],
        given_map: dict[Endpoint, list[DataInstance]],
        transform2inst: dict[Transform, TransformInstance],
        transforms: list[TransformInstanceLibrary|TransformInstanceLibraryView],
        target_names: list[str],
        target_model: Transform,
    ):
        names = cases.samples_of(set(failed))
        lines = [
            f"  [{lbl}]: {'; '.join(failed[c])}"
            for c in sorted(failed) for lbl in cases.samples_of({c})
        ]
        msg = f"no plan carries [{len(names)}] sample(s) to {target_names}:\n" + "\n".join(lines)
        Log.Error(msg)
        hints = [PlanHint(kind="dropped_samples", target=",".join(target_names), message=msg)]
        hints += _diagnose_plan_failure(
            target_model=target_model,
            target_names=target_names,
            given_map=given_map,
            transform2inst=transform2inst,
            solver_result=result,
            type_lookups=list(transforms),
        )
        return cls(
            given=[],
            targets=[],
            steps=[],
            _solver_result=result,
            _solver_cases=[(*solver_case, result)],
            dropped_targets=list(target_names),
            dropped_samples=names,
            hints=hints,
        )

    @classmethod
    def _Assemble(
        cls,
        result,
        solver_case: tuple[str, tuple],
        given_map: dict[Endpoint, list[DataInstance]],
        transform2inst: dict[Transform, TransformInstance],
        inst2trlib: dict[TransformInstance, TransformInstanceLibrary],
        transforms: list[TransformInstanceLibrary|TransformInstanceLibraryView],
        target_names: list[str],
        target_model: Transform,
    ):
        if not result.complete or not result.dependency_plan:
            failure_hints = _diagnose_plan_failure(
                target_model=target_model,
                target_names=target_names,
                given_map=given_map,
                transform2inst=transform2inst,
                solver_result=result,
                type_lookups=list(transforms),
            )
            return cls(
                given=[],
                targets=[],
                steps=[],
                _solver_result=result,
                _solver_cases=[(*solver_case, result)],
                dropped_targets=list(target_names),
                hints=failure_hints,
            )

        _absorb_givens(given_map, result.dependency_plan[0], result.merged_endpoints)

        solution = result


        class CanonicalInstanceRegistry:
            def __init__(self):
                self._registry: dict[tuple[str, ...], DataInstance] = {}

            def get_or_create(self, key: tuple[str, ...], factory):
                if key not in self._registry:
                    self._registry[key] = factory()
                return self._registry[key]

        canonical = CanonicalInstanceRegistry()
        instance_map: dict[Endpoint, list[DataInstance]] = {k:_dedupe_instances(v) for k, v in given_map.items()}
        steps: dict[Application, WorkflowStep] = {}
        used_endpoints: set[Endpoint] = set()
        target_meta: dict[Endpoint, list[WorkflowTarget]] = {}
        target_appls = [a for a in solution.dependency_plan if sum(len(g) for g in a.produced)==0]
        target_endpoints = {e for appl in target_appls for e in appl.used.values()}
        dep_to_name: dict[Dependency, str] = dict(zip(target_model.requires, target_names))
        ep_dep_queue: dict[Endpoint, list[Dependency]] = {}
        for _appl in target_appls:
            for _d, _e in _appl.used.items():
                if _d in dep_to_name:
                    ep_dep_queue.setdefault(_e, []).append(_d)
        resolved_deps: set[Dependency] = set()
        applies = [a for a in solution.dependency_plan if len(a.used)>0 and sum(len(g) for g in a.produced)>0]
        for i, appl in enumerate(applies):
            tr = transform2inst[appl.transform]
            _lib = inst2trlib[tr]

            _insts: dict[tuple, DataInstance] = {}
            for j, pgroup in enumerate(appl.produced):
                for d, e in pgroup.items():
                    dk = Endpoint(d.properties)
                    dtname = _lib.GetName(dk)

                    _instance = DataInstance(
                        path = Path(e.key+e.GetPreferredFileExtension()),
                        dtype = e,
                        dtype_name = dtname, 
                        parent_lib = _lib,
                    )
                    instance_key = (
                        "generated",
                        appl.Signature(),
                        d.key,
                        e.key,
                        dtname,
                    )
                    _instance = canonical.get_or_create(instance_key, lambda: _instance)
                    instance_map[e] = _dedupe_instances(instance_map.get(e, []) + [_instance])
                    _insts[(j, d, e)] = _instance


            used_endpoints |= {e for e in appl.used.values()}
            step = WorkflowStep(
                order=i+1,
                dependency_map={d:list(instance_map[e]) for d, e in itertools.chain(appl.used.items(), [(d, e) for pgroup in appl.produced for d, e in pgroup.items()])},
                transform=tr,
                transform_library=_lib,
            )
            steps[appl] = step
            for j, pgroup in enumerate(appl.produced):
                for d, e in pgroup.items():
                    if e not in target_endpoints: continue
                    # One endpoint can fill several targets: an OPERA-MS
                    # assembly is both the hybrid target and the assembly.
                    deps = dict.fromkeys(ep_dep_queue.pop(e, ()))
                    assert deps, f"no target dep matched produced endpoint [{e}]"
                    resolved_deps |= deps.keys()
                    target_meta[e] = target_meta.get(e, []) + [
                        WorkflowTarget(
                            name=dep_to_name[d_target],
                            instance=_insts[(j, d, e)],
                            producing_step=step,
                        )
                        for d_target in deps
                    ]

        def _collect_ancestor_endpoints(endpoints: set[Endpoint], pool: set[Endpoint]) -> set[Endpoint]:
            result = set(endpoints)
            frontier = set(endpoints)
            while frontier:
                next_frontier = set()
                for ep in frontier:
                    for parent in ep.parents:
                        if parent not in result and parent in pool:
                            result.add(parent)
                            next_frontier.add(parent)
                frontier = next_frontier
            return result

        given_pool = set(given_map.keys())
        used_endpoints = _collect_ancestor_endpoints(used_endpoints, given_pool)

        _given = []
        _seen_given = set()
        for e, lst in given_map.items():
            if e not in used_endpoints:
                continue
            for inst in lst:
                if inst.instance_id in _seen_given:
                    continue
                _seen_given.add(inst.instance_id)
                _given.append(inst)
        # A target bound to an input is met by it: nothing makes it and nothing
        # publishes it. Such a target only anchors the lineage of the targets under it.
        held = {d for a in target_appls for d, e in a.used.items() if e in given_map}
        dropped_targets = []
        for d, nm in dep_to_name.items():
            if d not in resolved_deps and d not in held:
                Log.Warn(f"target [{nm}] was requested but not included in plan"
                         " — check if group_by dependency can be satisfied from given inputs")
                dropped_targets.append(nm)

        built_steps = [s for a, s in steps.items()]
        plan_hints: list[PlanHint] = []
        if not built_steps or dropped_targets:
            plan_hints = _diagnose_plan_failure(
                target_model=target_model,
                target_names=target_names,
                given_map=given_map,
                transform2inst=transform2inst,
                solver_result=result,
                type_lookups=list(transforms),
            )

        return cls(
            given=_given,
            targets=[x for g in target_meta.values() for x in g],
            steps=built_steps,
            _solver_result=result,
            _solver_cases=[(*solver_case, result)],
            dropped_targets=dropped_targets,
            hints=plan_hints,
        )

    def BuildDAG(self, *, font: str = 'Arial', blacklist_namespaces: set[str]={"lib", "containers", "env"}, show_step_order: bool = False, show_namespaces: bool = True, label_mode: LabelMode = LabelMode.COLUMN, target_sink: bool = False, colour: str = "module", theme: str = "light", background: bool = True, mode: DagMode = DagMode.PLAIN, blacklist: Iterable[Endpoint] = (), legend_columns: int = 0, monochrome: bool = False, colour_palette: Sequence[str] | None = None, colour_overrides: Mapping[str, str] | None = None, given_root: bool = False) -> DagRenderer:
        def _get_ns(name: str) -> str:
            if "::" in name:
                ns, _ = name.split("::", maxsplit=1)
                return ns
            return name

        # A library may declare its own environments (bench::checkm2.env), outside the env namespace.
        def _hidden(name: str) -> bool:
            return _get_ns(name) in blacklist_namespaces or ("env" in blacklist_namespaces and name.endswith(".env"))

        r = DagRenderer(font=font, label_mode=label_mode, colour=colour, theme=theme, background=background, mode=mode, blacklist=blacklist, legend_columns=legend_columns, monochrome=monochrome, colour_palette=colour_palette, colour_overrides=colour_overrides)
        def _type_label(dtype_name: str) -> Label:
            if "::" in dtype_name:
                ns, name = dtype_name.split("::", maxsplit=1)
                if not show_namespaces:
                    return Label(name=name)
                return Label(name=name, namespace=ns, full=dtype_name)
            return Label(name=dtype_name, full=dtype_name)

        if given_root:
            r.add_node(NodeKind.TRANSFORM, "given")

        given_inst_names: set[str] = set()
        k2names: dict[Endpoint, set[str]] = {}
        for x in self.given:
            if _hidden(x.dtype_name): continue
            k2names[x.dtype] = k2names.get(x.dtype, set()) | {x.dtype_name}
        parents: set[Endpoint] = set()
        for e in k2names:
            for p in e.parents:
                parents.add(p) # type: ignore
        shown_parents: set[str] = set()
        for p in parents:
            if p not in k2names: continue
            for inst in k2names[p]:
                if _hidden(inst): continue
                shown_parents.add(inst)
        for e, insts_all in k2names.items():
            insts = [i for i in insts_all if not _hidden(i)]
            if len(insts) == 0: continue
            for inst_name in insts:
                for p in e.parents:
                    if p not in k2names: continue
                    pinsts = [i for i in k2names[p] if i in shown_parents] # type: ignore
                    for pname in pinsts:
                        r.add_edge(pname, inst_name)
                r.add_node(NodeKind.DATA, inst_name, _type_label(inst_name), dtype=e)
                if given_root:
                    r.add_edge("given", inst_name)
                else:
                    r.mark_given(inst_name)
                given_inst_names.add(inst_name)

        given_ids = {x.instance_id for x in self.given}

        def _data_node(x) -> str:
            """The node a data instance draws as.

            A given is one node per TYPE. Its instance ids are per-sample leaf
            ids, so a 208-sample plan would otherwise put 208 nodes where the
            plan means one input.

            Everything a step makes is one node per INSTANCE, because that id is
            the slot, and a slot is structural: one per branch, and the same
            whether the plan carries one sample or two hundred. Keying those by
            type name too is what drew two arms binning their own assembly as a
            single `binning_bam` fed by both aligners and read by both binners
            -- a join neither arm runs.
            """
            if x.instance_id in given_ids:
                return x.dtype_name
            r.add_node(NodeKind.DATA, x.instance_id, _type_label(x.dtype_name), dtype=x.dtype)
            return x.instance_id

        for step in self.steps:
            transform_name = f"{step.order} {step.transform.name}"
            tool = step.transform.name or step.transform.GetKey()
            r.add_node(NodeKind.TRANSFORM, transform_name, Label(
                name=tool,
                namespace=f"step {step.order}" if show_step_order else "",
                full=transform_name if show_step_order else tool,
            ))
            inputs, outputs = [], []
            for acc, deps in [
                (inputs, step.transform.model.requires),
                (outputs, [d for g in step.transform.model.produces for d in g]),
            ]:
                for d in deps:
                    insts = step.dependency_map[d]
                    nodes = {
                        _data_node(x) for x in insts
                        if not _hidden(x.dtype_name)
                    }
                    if len(nodes) == 0: continue
                    acc += list(nodes)
            for name in inputs:
                r.add_edge(name, transform_name)
            for name in outputs:
                r.add_edge(transform_name, name)
            # What the tool asks for, rather than what this step bound it to.
            # The legend draws a transform once, and a requirement met by a
            # subtype at four different steps is still one requirement -- only
            # the library knows the declared name, since a Dependency carries
            # properties and no name of its own. A dep that signs with lineage
            # is not in the library under any name; leaving it out is right,
            # because it is not what the transform declared either.
            _lib = getattr(step, "transform_library", None)
            if _lib is not None:
                named: dict[str, Endpoint] = {}
                def _named(deps):
                    out = []
                    for d in deps:
                        t = Endpoint(d.properties)
                        try:
                            n = _lib.GetName(t)
                        except KeyError:
                            continue
                        if n and not _hidden(n):
                            out.append(n)
                            named[n] = t
                    return out
                r.declare(
                    transform_name,
                    _named(step.transform.model.requires),
                    _named([d for g in step.transform.model.produces for d in g]),
                    named,
                )

        target_names = {_data_node(x.instance) for x in self.targets}
        for inst_name in given_inst_names:
            if inst_name in target_names: continue
            if r.out_degree(inst_name) == 0:
                r.remove_node(inst_name)
        if "given" not in target_names and r.out_degree("given") == 0:
            r.remove_node("given")

        for target in target_names:
            r.mark(NodeKind.TARGET, target)
        if target_sink:
            r.add_node(NodeKind.TRANSFORM, "target")
            for target in target_names:
                r.add_edge(target, "target")

        return r

    def RenderDAG(self, path_base: Path|str, format: str ='svg', *, font: str = 'Arial', blacklist_namespaces: set[str]={"lib", "containers", "env"}, show_step_order: bool = False, show_namespaces: bool = True, label_mode: LabelMode = LabelMode.COLUMN, target_sink: bool = False, colour: str = "module", theme: str = "light", background: bool = True, mode: DagMode = DagMode.PLAIN, blacklist: Iterable[Endpoint] = (), legend_columns: int = 0, monochrome: bool = False, colour_palette: Sequence[str] | None = None, colour_overrides: Mapping[str, str] | None = None, given_root: bool = False):
        return self.BuildDAG(
            font=font,
            blacklist_namespaces=blacklist_namespaces,
            show_step_order=show_step_order,
            show_namespaces=show_namespaces,
            label_mode=label_mode,
            target_sink=target_sink,
            colour=colour,
            theme=theme,
            background=background,
            mode=mode,
            blacklist=blacklist,
            legend_columns=legend_columns,
            monochrome=monochrome,
            colour_palette=colour_palette,
            colour_overrides=colour_overrides,
            given_root=given_root,
        ).render(path_base, format)
