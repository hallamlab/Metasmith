from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Literal

from ..models.libraries import Resources, TransformInstance

SET_FORM = '{"type": <target>, "set": {"type": <set type>, "members": [<member>, ...]}}'

@dataclass(frozen=True)
class TargetSet:
    """A member set: one parent that fills a variadic requirement, one element per member type, each a `dtype_name`."""
    dtype_name: str
    members: tuple[str, ...]

@dataclass(frozen=True)
class TargetSpec:
    dtype_name: str
    parents: tuple["TargetSpec|TargetSet", ...] = ()

    @property
    def sets(self) -> tuple[TargetSet, ...]:
        return tuple(p for p in self.parents if isinstance(p, TargetSet))

class TargetBuilder:
    def __init__(self) -> None:
        self._items: list[TargetSpec] = []

    def Add(self, target_type: str, parents: Iterable[TargetSpec]|None=None) -> TargetSpec:
        assert "::" in target_type, f'expected @type to in the form of "namespace::type_name" but got [{target_type}]'
        parents = tuple(parents or ())
        for p in parents:
            assert isinstance(p, (TargetSpec, TargetSet)), (
                f'target [{target_type}] was given [{p!r}] as a parent, which is'
                ' a type name rather than a handle. Parents are the TargetSpec'
                ' values Add returns; pass the handle you got back from the'
                " parent's own Add."
            )
        set_types = [p.dtype_name for p in parents if isinstance(p, TargetSet)]
        assert len(set(set_types)) == len(set_types), f"target [{target_type}] names two member sets of one type: {set_types}"
        spec = TargetSpec(target_type, parents)
        for existing in self._items:
            assert existing != spec, f'target [{target_type}] with identical parents already added'
        self._items.append(spec)
        return spec

    def Set(self, set_type: str, *unnamed: str, members: Iterable[str]|None=None) -> TargetSet:
        """A set of `set_type`: every member must be a `set_type`, and the set type what the target's variadic transform takes."""
        assert not unnamed and members is not None and "::" in set_type, (
            f"a member set names its type, then its members: Set(<set type>, members=[...]);"
            f" got Set({', '.join(map(repr, (set_type, *unnamed)))})"
        )
        members = tuple(members)
        assert members, f"a set of [{set_type}] has at least one member"
        assert len(set(members)) == len(members), f"a set of [{set_type}] names a member twice: {members}"
        return TargetSet(set_type, tuple(sorted(members)))

    def AddAll(self, target_types: Iterable[str|dict]) -> list[TargetSpec]:
        specs: list[TargetSpec] = []
        for i, target in enumerate(target_types):
            if isinstance(target, str):
                name, parents = target, ()
            else:
                name = target.get("type")
                assert name, f"target #{i + 1} has no type"
                parents = tuple(target.get("parents") or ())
            handles = []
            for p in parents:
                assert isinstance(p, int) and 0 <= p < len(specs), (
                    f"target #{i + 1} [{name}] names parent #{p + 1 if isinstance(p, int) else p}, "
                    f"which is not one of the {len(specs)} target(s) declared before it"
                )
                handles.append(specs[p])
            if not isinstance(target, str):
                assert not ("set" in target and "sets" in target), f"target #{i + 1} [{name}] gives both [set] and [sets]; give one"
                raw_sets = [target["set"]] if "set" in target else target.get("sets") or []
                handles += [self._set_from_wire(i, name, raw) for raw in raw_sets]
            specs.append(self.Add(name, parents=handles or None))
        return specs

    def _set_from_wire(self, i: int, name: str, raw) -> TargetSet:
        assert isinstance(raw, dict) and set(raw) == {"type", "members"}, (
            f"target #{i + 1} [{name}] gives its set as {raw!r}; a set names its type, then its members: {SET_FORM}"
        )
        assert raw["members"], f"target #{i + 1} [{name}] has a set of [{raw['type']}] with no members; pick at least one"
        return self.Set(raw["type"], members=raw["members"])

    def Pack(self) -> list[str|dict]:
        """The `AddAll` form: a bare name, or a dict with parent indices and a typed member set."""
        index = {s: i for i, s in enumerate(self._items)}
        out: list[str|dict] = []
        for s in self._items:
            parents = [index[p] for p in s.parents if isinstance(p, TargetSpec)]
            if not parents and not s.sets:
                out.append(s.dtype_name)
                continue
            d: dict = {"type": s.dtype_name}
            if parents: d["parents"] = parents
            sets = [{"type": t.dtype_name, "members": list(t.members)} for t in s.sets]
            if len(sets) == 1: d["set"] = sets[0]
            elif sets: d["sets"] = sets
            out.append(d)
        return out

    def resolve(self) -> list[TargetSpec]:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

ResourceOverrides = dict[int|Literal["all"]|Literal["*"]|str|TransformInstance, Resources]
