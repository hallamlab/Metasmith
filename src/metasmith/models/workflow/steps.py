# `WorkflowStep.dependency_map` is bound as a property *below* the class body on
# purpose: the field is an `InitVar`, and letting `@dataclass` see a
# class-attribute default of the same name would shadow that declaration. The
# setter treats an empty dict as "not resolved yet", so an `Unpack` that has not
# yet run `_resolve_dependency_map` does not wipe explicitly-passed views.
#
# `_resolve_dependency_map` indexes each instance under all of `instance_id`,
# `_key` and `legacy_key`, which is what lets a plan written by an older version
# resolve against a library that has since re-minted ids.
from __future__ import annotations

import itertools
from dataclasses import dataclass, field, InitVar

from ...logging import Log
from ..libraries import (
    DataInstance, DataInstanceLibrary, TransformInstance, TransformInstanceLibrary,
)
from ..solver import Dependency, Endpoint
from ..variadic import MemberNames, TokenOf

# The standard library's image fetch. A setup run gets one step of it per tool image.
PULL_TRANSFORM = "pullContainer"

STEP_SCHEMAS = ("v1", "v2", "v3", "v4")


@dataclass
class WorkflowStep:
    order: int
    dependency_map: InitVar[dict[Dependency, list[DataInstance]]]
    transform: TransformInstance
    transform_library: TransformInstanceLibrary
    uses: list[DataInstance] = field(default_factory=list)
    produces: list[list[DataInstance]] = field(default_factory=list)
    _raw_dependency_map: dict|None = None
    _raw_instances: dict[str, DataInstance]|None = None
    # The names of the cases this step serves. A plan of one case does not pack
    # them, so its steps key as before.
    cases: list[str] = field(default_factory=list)
    # The product group of each instance of a product, in dependency_map
    # order, keyed by the product's key. A fork step has one instance per
    # group it reached, so a product two groups share has two. A step without
    # it has each product instance in every group that declares the product.
    groups: dict[str, list[int]] = field(default_factory=dict)

    def __post_init__(self, dependency_map: dict[Dependency, list[DataInstance]]):
        self._dependency_map: dict[Dependency, list[DataInstance]] = {}
        self.dependency_map = dependency_map

    def _get_dependency_map(self) -> dict[Dependency, list[DataInstance]]:
        return self._dependency_map

    def _set_dependency_map(self, value: dict[Dependency, list[DataInstance]]):
        self._dependency_map = value
        if value:
            self.RefreshViews()

    @property
    def group_by_instances(self):
        return self.dependency_map.get(self.transform.group_by, [])

    def RefreshViews(self):
        self.uses = [
            inst
            for dep in self.transform.model.requires
            for inst in self.dependency_map.get(dep, [])
        ]
        self.produces = [
            [inst for dep in dep_group for inst in self.ProductsOf(g, dep)]
            for g, dep_group in enumerate(self.transform.model.produces)
        ]

    def ProductsOf(self, g: int, dep: Dependency) -> list[DataInstance]:
        insts = self.dependency_map.get(dep, [])
        gs = self.groups.get(dep.key)
        if gs is None:
            return list(insts)
        return [x for x, k in zip(insts, gs) if k == g]

    def Pack(self):
        all_instances: dict[str, DataInstance] = {}
        for lst in self.dependency_map.values():
            for inst in lst:
                all_instances[inst.instance_id] = inst
        packed = dict(
            order=self.order,
            schema="v2",
            instances={k:v.Pack() for k, v in all_instances.items()},
            dependency_map={k.key:[v.instance_id for v in lst] for k, lst in self.dependency_map.items()},
            transform=f"{self.transform_library.GetKey()}::{self.transform._path}",
        )
        if self.transform.bare is not None:
            # The file names the bare transform; v3 adds the member set that specializes it, v4 one per variadic requirement.
            sets = [MemberNames(ms) for ms in self.transform.model.members]
            if len(sets) == 1:
                packed["schema"], packed["members"] = "v3", sets[0]
            else:
                packed["schema"], packed["sets"] = "v4", sets
            packed["token"] = TokenOf(self.transform.model.produces[0][0])
        if self.cases:
            packed["cases"] = list(self.cases)
        if self.groups:
            packed["groups"] = {k: list(v) for k, v in self.groups.items()}
        return packed

    @classmethod
    def Unpack(cls, raw: dict, libraries: dict[str, DataInstanceLibrary]):
        lib_key, transform_path = raw["transform"].split("::")
        lib = libraries[lib_key]
        assert isinstance(lib, TransformInstanceLibrary)
        tr = lib.GetTransform(transform_path)
        assert tr is not None
        schema = raw.get("schema", "v1")
        if schema not in STEP_SCHEMAS:
            raise ValueError(f"workflow step [{raw['order']}] has schema [{schema}]; this version reads {STEP_SCHEMAS}")
        sets = [raw["members"]] if "members" in raw else raw.get("sets")
        if sets:
            tr = tr.Specialized([[Endpoint(set(m)) for m in ms] for ms in sets], raw["token"])
        raw_instances: dict[str, DataInstance]|None = None
        uses: list[DataInstance] = []
        produces: list[list[DataInstance]] = []
        if "instances" in raw:
            raw_instances = {k:DataInstance.Unpack(v, libraries) for k, v in raw["instances"].items()}
        else:
            uses = [DataInstance.Unpack(inst, libraries) for inst in raw.get("uses", [])]
            produces = [[DataInstance.Unpack(inst, libraries) for inst in g] for g in raw.get("produces", [])]
        return cls(
            order=raw["order"],
            dependency_map={},
            uses=uses,
            produces=produces,
            _raw_dependency_map = raw["dependency_map"],
            _raw_instances=raw_instances,
            transform=tr,
            transform_library=lib,
            cases=list(raw.get("cases", [])),
            groups={k: list(v) for k, v in raw.get("groups", {}).items()},
        )

    def _resolve_dependency_map(self):
        assert self._raw_dependency_map is not None
        if self._raw_instances is not None:
            data = {}
            for inst in self._raw_instances.values():
                for k in {inst.instance_id, inst._key, inst.legacy_key}:
                    data[k] = inst
        else:
            raw_data = itertools.chain(self.uses, [d for g in self.produces for d in g])
            data = {}
            for inst in raw_data:
                for k in {inst.instance_id, inst._key, inst.legacy_key}:
                    data[k] = inst
        tr = self.transform.model
        deps = {d.key:d for d in itertools.chain(tr.requires, [d for g in tr.produces for d in g])}
        dep_map: dict[Dependency, list[DataInstance]] = {}
        for dep_key, ids in self._raw_dependency_map.items():
            if dep_key not in deps:
                raise ValueError(f"workflow step [{self.order}] names dependency [{dep_key}], which [{self.transform.name}] does not declare")
            missing = [v for v in ids if v not in data]
            if len(missing)>0:
                Log.Warn(f"missing [{len(missing)}] DataInstances for dependency [{dep_key}] while unpacking workflow step [{self.order}]")
            dep_map[deps[dep_key]] = [data[v] for v in ids if v in data]
        self.dependency_map = dep_map

WorkflowStep.dependency_map = property(  # type: ignore[assignment]
    WorkflowStep._get_dependency_map,
    WorkflowStep._set_dependency_map,
)

@dataclass
class WorkflowTarget:
    name: str
    instance: DataInstance
    producing_step: WorkflowStep
    case: str|None = None

    def Pack(self):
        packed = dict(
            name=self.name,
            instance=self.instance.Pack(),
            producing_step=dict(order=self.producing_step.order, name=self.producing_step.transform.name),
        )
        if self.case is not None:
            packed["case"] = self.case
        return packed

    @classmethod
    def Unpack(cls, raw: dict, libraries: dict[str, DataInstanceLibrary], given: dict[str, DataInstance], steps: dict[int, WorkflowStep]):
        inst = DataInstance.Unpack(raw["instance"], libraries)
        producing_step = steps[raw["producing_step"]["order"]]
        return cls(
            name=raw["name"],
            instance=inst,
            producing_step=producing_step,
            case=raw.get("case"),
        )
