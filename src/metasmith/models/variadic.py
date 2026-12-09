"""Variadic requirements: a target names a member set, and the planner specializes the variadic slot per member before the solver sees it."""
from __future__ import annotations

from typing import TYPE_CHECKING, Callable, Iterable, Mapping, Sequence

from .solver import Dependency, Endpoint, Node, Transform

if TYPE_CHECKING:
    from .libraries import TransformInstance, TransformInstanceLibrary


class VariadicError(ValueError):
    pass


TOKEN = "members:"


def SetToken(sets: Iterable[Iterable[str]]) -> str:
    """One property naming a combination of member sets, so two combinations are two types and neither subsumes the other."""
    # One token per set would let a product of sets A and B satisfy a target that names A alone.
    return TOKEN + "|".join(sorted("+".join(sorted(names)) for names in sets))


def StripToken(properties: Iterable[str]) -> set[str]:
    return {p for p in properties if not p.startswith(TOKEN)}


def TokenOf(slot: Dependency) -> str:
    tokens = [p for p in slot.properties if p.startswith(TOKEN)]
    assert len(tokens) == 1, f"target slot {sorted(slot.properties)} does not carry one set token"
    return tokens[0]


def MemberNames(group: Iterable[Node]) -> list[list[str]]:
    return [sorted(n.properties) for n in group]


def Assign(tr: Transform, groups: Sequence[Sequence[Node]]) -> list[int]:
    filled: dict[int, Sequence[Node]] = {}
    for g in groups:
        fits = [i for i, v in enumerate(tr.variadics) if all(n.IsA(v) for n in g)]
        if len(fits) != 1:
            why = "fits no" if not fits else "fits more than one"
            raise VariadicError(f"member set {MemberNames(g)} {why} variadic requirement of [{tr}]; give its variadic requirements disjoint types")
        if fits[0] in filled:
            raise VariadicError(f"member sets {MemberNames(filled[fits[0]])} and {MemberNames(g)} fill one variadic requirement of [{tr}]")
        filled[fits[0]] = g
    unfilled = [sorted(v.properties) for k, v in enumerate(tr.variadics) if k not in filled and not tr.defaults[k]]
    if unfilled:
        raise VariadicError(f"[{tr}] takes {len(tr.variadics)} member sets, not {len(groups)}: {unfilled} has no default")
    return list(filled)


def Specialize(tr: Transform, sets: Sequence[Sequence[Node]], token: str) -> tuple[Transform, dict[Dependency, Dependency]]:
    """One ordinary slot per member in place of each variadic slot; every product carries the token of the sets.

    A variadic requirement no set fills takes its default. Returns the specialized model, whose `members` are its member
    slots per bare variadic requirement in declared order, and the map from each other bare dependency to its copy.
    """
    assert tr.variadics, f"[{tr}] has no variadic requirement"
    if not all(sets):
        raise VariadicError(f"[{tr}] needs at least one member for each variadic requirement")
    named = dict(zip(Assign(tr, sets), sets))
    ordered: list[list[Node]] = []
    for k, default in enumerate(tr.defaults):
        members = named.get(k, default)
        props = [frozenset(m.properties) for m in members]
        if len(set(props)) != len(props):
            raise VariadicError(f"[{tr}] names one member type twice; members must be distinct types")
        ordered.append(sorted(members, key=lambda m: sorted(m.properties)))

    out = Transform()
    out.members = [[] for _ in tr.variadics]
    position = {id(v): k for k, v in enumerate(tr.variadics)}
    remap: dict[Dependency, Dependency] = {}
    for r in tr.requires:
        parents = {remap[p] for p in r.parents}
        if id(r) in position:
            k = position[id(r)]
            out.members[k] = [out.AddRequirement(properties=m.properties, parents=parents) for m in ordered[k]]
        else:
            remap[r] = out.AddRequirement(properties=r.properties, parents=parents)
    for i, group in enumerate(tr.produces):
        if i > 0: out.NewProductGroup()
        for p in group:
            parents: set[Dependency] = set()
            for a in p.parents:
                parents |= set(out.members[position[id(a)]]) if id(a) in position else {remap[a]}
            remap[p] = out.AddProduct(properties=set(p.properties) | {token}, parents=parents)
    return out, remap


def _makes(tr: Transform, t: Node) -> bool:
    return any(p.IsA(t) for g in tr.produces for p in g)


def _accepting(target: Node, models: Iterable[Transform]) -> list[Dependency]:
    return [v for tr in models if _makes(tr, target) for v in tr.variadics]


def _attempt(candidates: Iterable, attempt: Callable) -> tuple[list, list[str]]:
    done, why = [], []
    for c in candidates:
        try:
            done.append(attempt(c))
        except VariadicError as e:
            why.append(str(e))
    return done, why


def CheckSet(target: str, sets: Sequence[tuple[str, Sequence[str]]], types: Mapping[str, Node], models: Iterable[Transform]) -> None:
    """Each member is its set's type, and some variadic transform that makes the target takes each set type where its members go; `types` maps every name to its node."""
    for set_type, members in sets:
        bad = [m for m in members if not types[m].IsA(types[set_type])]
        if bad:
            raise VariadicError(f"target [{target}]: {bad} are not a [{set_type}]; a member carries every property of its set's type")
    groups = [[types[m] for m in members] for _, members in sets]

    def takes(tr: Transform) -> bool:
        return all(types[t].IsA(tr.variadics[k]) for (t, _), k in zip(sets, Assign(tr, groups)))

    taken, why = _attempt((tr for tr in models if tr.variadics and _makes(tr, types[target])), takes)
    if not any(taken):
        wanted = " and ".join(f"a set of [{t}]" for t, _ in sets)
        raise VariadicError("; ".join([f"target [{target}]: no variadic transform that makes it takes {wanted}", *why]))


def SetTypes(target: Node, types: Mapping[str, Node], models: Iterable[Transform]) -> list[str]:
    """The named types a set on `target` may be of, broadest first: each fills the variadic requirement of a transform that makes the target."""
    takes = _accepting(target, models)
    return sorted((n for n, t in types.items() if any(t.IsA(v) for v in takes)), key=lambda n: (len(types[n].properties), n))


def SetCandidates(set_type: Node, types: Mapping[str, Node], models: Iterable[Transform]) -> list[str]:
    """The named types that may join a set of `set_type`: each is a narrower `set_type` and some transform makes it.

    The set type itself is left out: every member's product makes it, so as a member it would stand for any of them.
    """
    models = list(models)
    return sorted(
        n for n, t in types.items()
        if t.IsA(set_type) and t.properties != set_type.properties and any(_makes(tr, t) for tr in models)
    )


def SpecializeCases(
    sets_by_case: Sequence[Mapping[Dependency, Sequence[Sequence[Endpoint]]]],
    targets: Sequence[Transform],
    transform2inst: dict[Transform, TransformInstance],
    inst2trlib: dict[TransformInstance, TransformInstanceLibrary],
) -> list[list[Transform]]:
    """Swap every bare variadic model in the planner's maps for the specializations its defaults and the cases' member sets ask for.

    Returns, per case, the models that case may solve with: every fixed model, that case's own specializations, and
    each default specialization whose product the case names no set for.
    Equal specializations across cases are one instance. A bare variadic model never reaches the solver, because it
    would fill its product from the fixed slots alone.
    """
    bare = [i for m, i in transform2inst.items() if m.variadics]
    for i in bare:
        del transform2inst[i.model]
    # A default carries the token a target naming the same sets would, so that target reuses it.
    defaults = [
        i.Specialized([], SetToken([inst2trlib[i].GetName(m) for m in d] for d in i.model.defaults))
        for i in bare if all(i.model.defaults)
    ]
    made = {sp.GetKey(): sp for sp in defaults}
    fixed = list(transform2inst)
    per_case: list[list[Transform]] = []
    for sets, target in zip(sets_by_case, targets):
        own: dict[str, TransformInstance] = {}
        wants: list[Node] = []
        for slot, member_sets in sets.items():
            token = TokenOf(slot)
            want = Node(properties=StripToken(slot.properties), parents=set())
            wants.append(want)
            takers, why = _attempt((i for i in bare if _makes(i.model, want)), lambda i: i.Specialized(member_sets, token))
            if not takers:
                raise VariadicError("; ".join([f"no variadic transform makes {sorted(want.properties)} from {[MemberNames(g) for g in member_sets]}", *why]))
            for sp in takers:
                own[sp.GetKey()] = made.setdefault(sp.GetKey(), sp)
        # A set named for a product replaces every default that makes it, for the whole case, so an unnamed consumer
        # of that product cannot pull a default's members into the plan beside the named set.
        kept = [sp.model for sp in defaults if not any(_makes(sp.model, w) for w in wants)]
        models = fixed + kept + [sp.model for sp in own.values()]
        for t in target.requires:
            if t in sets: continue
            if any(_makes(i.model, t) for i in bare) and not any(_makes(m, t) for m in models):
                raise VariadicError(f"target {sorted(t.properties)} is made only by a variadic transform; name its members as a set")
        per_case.append(models)
    for sp in made.values():
        transform2inst[sp.model] = sp
        inst2trlib[sp] = inst2trlib[sp.bare]
    return per_case
