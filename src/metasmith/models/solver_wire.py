from __future__ import annotations

import copy
import hashlib
import json
import os
from collections import OrderedDict
from dataclasses import dataclass
from typing import Iterable, Sequence

from .solver import Application, Dependency, Endpoint, Node, Solution, Transform

@dataclass
class EncodedProblem:
    payload: dict
    nodes: list[Node]
    transforms: list[Transform]
    properties: list[str]
    dep_nodes: dict[int, Dependency]
    given_transform: Transform
    given_application: Application

class _Interner:
    def __init__(self) -> None:
        self.properties: list[str] = []
        self._prop_index: dict[str, int] = {}
        self.nodes: list[Node] = []
        self._node_index: dict[Node, int] = {}
        self.encoded: list[dict] = []

    def property(self, p: str) -> int:
        i = self._prop_index.get(p)
        if i is None:
            i = len(self.properties)
            self._prop_index[p] = i
            self.properties.append(p)
        return i

    def node(self, n: Node) -> int:
        i = self._node_index.get(n)
        if i is not None: return i
        parents = sorted(self.node(p) for p in sorted(n.parents, key=lambda x: x.Signature()))
        props = sorted(self.property(p) for p in sorted(n.properties))
        i = len(self.nodes)
        self._node_index[n] = i
        self.nodes.append(n)
        self.encoded.append({"props": props, "parents": parents})
        return i

def build_given_transform(given: Sequence[set[Endpoint]]) -> tuple[Transform, Application, list[list[Endpoint]]]:
    assert len(given) > 0, "nothing given"
    given_tr = Transform()
    given_appl = Application(initial_timeline=0, transform=given_tr, used={}, produced=[])
    groups: list[list[Endpoint]] = []
    for i, group in enumerate(given):
        assert len(group) > 0, f"input group [{i}] was empty"
        if i > 0: given_tr.NewProductGroup()
        pgroup: dict[Dependency, Endpoint] = {}
        ordered = sorted(group, key=lambda x: x.Signature())
        for e in ordered:
            pgroup[given_tr.AddProduct(e)] = e
        given_appl.produced.append(pgroup)
        groups.append(ordered)
    return given_tr, given_appl, groups

def encode_problem(
    given: Sequence[set[Endpoint]],
    transforms: Iterable[Transform],
    target: Transform,
    *,
    seed: int,
    max_iter: int,
    max_refine: int,
    wire_version: int,
    fork_groups: Sequence[tuple[Transform, int]] = (),
    partial: Sequence[Transform] = (),
    guide: Sequence[Transform] = (),
) -> EncodedProblem:
    given_tr, given_appl, groups = build_given_transform(given)
    caller_transforms = list(transforms)

    ordered_transforms: list[Transform] = []
    rank: dict[int, int] = {}
    def _rank(tr: Transform) -> int:
        i = rank.get(id(tr))
        if i is None:
            i = rank[id(tr)] = len(ordered_transforms)
            ordered_transforms.append(tr)
        return i
    given_index = _rank(given_tr)
    caller_indices = [_rank(tr) for tr in caller_transforms]
    target_index = _rank(target)

    it = _Interner()
    given_ids = [[it.node(e) for e in g] for g in groups]
    dep_nodes: dict[int, Dependency] = {}
    def _dep(d: Dependency) -> int:
        i = it.node(d)
        dep_nodes.setdefault(i, d)
        return i
    encoded_transforms = [
        {
            "requires": [_dep(d) for d in tr.requires],
            "produces": [[_dep(d) for d in pgroup] for pgroup in tr.produces],
        }
        for tr in ordered_transforms
    ]

    # By identity, like `_rank`: a partial solution, a guide or a choice naming a transform this
    # problem does not carry has nothing to say about it.
    payload_forks = [[rank[id(tr)], g] for tr, g in fork_groups if id(tr) in rank]
    payload_partial = [rank[id(tr)] for tr in partial if id(tr) in rank]
    payload_guide = [rank[id(tr)] for tr in guide if id(tr) in rank]
    extra: dict = {}
    if payload_forks: extra["fork_groups"] = payload_forks
    if payload_partial: extra["partial"] = payload_partial
    if payload_guide: extra["guide"] = payload_guide
    one_binding = [i for i, tr in enumerate(ordered_transforms) if tr.members]
    if one_binding: extra["one_binding"] = one_binding

    return EncodedProblem(
        payload={
            **extra,
            "wire_version": wire_version,
            "seed": seed,
            "max_iter": max_iter,
            "max_refine": max_refine,
            "n_properties": len(it.properties),
            "nodes": it.encoded,
            "transforms": encoded_transforms,
            "given_index": given_index,
            "caller_transforms": caller_indices,
            "target_index": target_index,
            "given": given_ids,
        },
        nodes=it.nodes,
        transforms=ordered_transforms,
        properties=it.properties,
        dep_nodes=dep_nodes,
        given_transform=given_tr,
        given_application=given_appl,
    )

def decode_plan(encoded: EncodedProblem, reply: dict) -> Solution:
    props = encoded.properties
    eps: list[Node] = []
    for row in reply["endpoints"]:
        src = row["source_node"]
        original = encoded.nodes[src] if src is not None else None
        if isinstance(original, Endpoint):
            eps.append(original)
            continue
        eps.append(Endpoint(
            {props[i] for i in row["props"]},
            parents={eps[j] for j in row["parents"]},
        ))

    def _slot(i: int) -> Dependency:
        d = encoded.dep_nodes.get(i)
        assert d is not None, f"node {i} is a plan slot but was never a dependency"
        return d

    def _group(tr: Transform, produced: list[dict]) -> int|None:
        if tr is encoded.given_transform or len(tr.produces) < 2: return None
        assert len(produced) == 1, f"a fork step carries {len(produced)} groups"
        got = set(produced[0])
        return next(i for i, g in enumerate(tr.produces) if set(g) == got)

    steps = []
    for st in reply["steps"]:
        tr = encoded.transforms[st["transform"]]
        produced = [{_slot(d): eps[e] for d, e in g} for g in st["produced"]]
        steps.append(Application(
            initial_timeline=st["timeline"],
            transform=tr,
            used={_slot(d): eps[e] for d, e in st["used"]},
            produced=produced,
            group=_group(tr, produced),
        ))

    return Solution(
        complete=reply["complete"],
        dependency_plan=steps,
        merged_endpoints={eps[k]: {eps[x] for x in v} for k, v in reply["merged"]},
        _iterations=reply["iterations"],
        _refiner_iterations=[(a, b) for a, b in reply["refiner_iterations"]],
        _relavent_transforms=[encoded.transforms[i] for i in reply["relevant_transforms"]],
    )

def solve_via_engine(
    info,
    given: Sequence[set[Endpoint]],
    transforms: Iterable[Transform],
    target: Transform,
    *,
    seed: int,
    max_iter: int,
    max_refine: int,
    fork_groups: Sequence[tuple[Transform, int]] = (),
    partial: Sequence[Transform] = (),
    guide: Sequence[Transform] = (),
) -> Solution:
    from .solver_engine import SOLVER_WIRE_VERSION

    encoded = encode_problem(
        given, transforms, target,
        seed=seed, max_iter=max_iter, max_refine=max_refine,
        wire_version=SOLVER_WIRE_VERSION,
        fork_groups=fork_groups, partial=partial, guide=guide,
    )
    return decode_plan(encoded, _search(info, encoded.payload))


_REPLIES: OrderedDict[str, dict] = OrderedDict()
_REPLIES_KEPT = 64


def _search(info, payload: dict) -> dict:
    """The engine's reply, remembered per problem.

    The payload names types, properties and lineage and nothing about where an
    input lives, so two solves differing only in their files' paths or values send
    identical bytes and get identical answers. `decode_plan` binds the reply to the
    caller's own endpoints, which is what keeps the path-dependent identities and
    staging out of this cache.
    """
    from .solver_engine import CallEngine

    settings = {k: v for k, v in os.environ.items() if k.startswith("MSM_SOLVER_")}
    key = hashlib.sha256(json.dumps([str(info.path), settings, payload], sort_keys=True).encode()).hexdigest()
    hit = _REPLIES.get(key)
    if hit is None:
        hit = _REPLIES[key] = CallEngine(info, "solve", payload)
        while len(_REPLIES) > _REPLIES_KEPT:
            _REPLIES.popitem(last=False)
    else:
        _REPLIES.move_to_end(key)
    return copy.deepcopy(hit)


def encode_reply(encoded: EncodedProblem, steps: Sequence[Application]) -> dict:
    node_ix = {n: i for i, n in enumerate(encoded.nodes)}
    prop_ix = {p: i for i, p in enumerate(encoded.properties)}
    rank = {id(t): i for i, t in enumerate(encoded.transforms)}
    ep_ix: dict[Node, int] = {}
    rows: list[dict] = []

    def _ep(e: Node) -> int:
        i = ep_ix.get(e)
        if i is not None: return i
        parents = sorted(_ep(p) for p in sorted(e.parents, key=lambda x: x.Signature()))
        i = ep_ix[e] = len(rows)
        rows.append({
            "props": sorted(prop_ix[p] for p in e.properties),
            "parents": parents,
            "source_node": node_ix.get(e),
        })
        return i

    encoded_steps = [
        {
            "transform": rank[id(a.transform)],
            "timeline": a.initial_timeline,
            "used": [[node_ix[d], _ep(e)] for d, e in a.used.items()],
            "produced": [[[node_ix[d], _ep(e)] for d, e in g.items()] for g in a.produced],
        }
        for a in steps
    ]
    return {
        "wire_version": encoded.payload["wire_version"],
        "complete": True,
        "no_path_possible": False,
        "endpoints": rows,
        "steps": encoded_steps,
        "merged": [],
        "relevant_transforms": [],
        "iterations": 0,
        "refiner_iterations": [],
    }
