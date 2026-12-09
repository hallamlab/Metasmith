from __future__ import annotations

import pytest

from metasmith.agents import TargetBuilder, TargetSpec


def test_add_returns_handle():
    tb = TargetBuilder()
    a = tb.Add("ns::t")
    assert isinstance(a, TargetSpec)
    assert a.dtype_name == "ns::t"
    assert a.parents == ()


def test_lineage_distinct_duplicates_are_allowed():
    tb = TargetBuilder()
    parent_a = tb.Add("ns::parent_a")
    parent_b = tb.Add("ns::parent_b")
    fork_a = tb.Add("ns::child", parents={parent_a})
    fork_b = tb.Add("ns::child", parents={parent_b})
    assert fork_a != fork_b
    specs = tb.resolve()
    assert specs == [parent_a, parent_b, fork_a, fork_b]
    assert len(tb) == 4


def test_structurally_identical_duplicate_is_rejected():
    tb = TargetBuilder()
    tb.Add("ns::t")
    with pytest.raises(AssertionError, match="identical parents"):
        tb.Add("ns::t")


def test_identical_duplicate_with_same_parents_is_rejected():
    tb = TargetBuilder()
    p = tb.Add("ns::parent")
    tb.Add("ns::t", parents={p})
    with pytest.raises(AssertionError, match="identical parents"):
        tb.Add("ns::t", parents={p})


def test_namespace_format_enforced():
    tb = TargetBuilder()
    with pytest.raises(AssertionError, match="namespace::type_name"):
        tb.Add("no_namespace_separator")


def test_resolve_preserves_insertion_order():
    tb = TargetBuilder()
    a = tb.Add("ns::a")
    b = tb.Add("ns::b", parents={a})
    c = tb.Add("ns::c", parents={a, b})
    specs = tb.resolve()
    assert specs.index(a) < specs.index(b) < specs.index(c)


def test_member_set_is_a_parent_and_takes_part_in_equality():
    tb = TargetBuilder()
    asm = tb.Add("ns::asm")
    a = tb.Add("ns::refined", parents=[asm, tb.Set("ns::b", members=["ns::b2", "ns::b1"])])
    b = tb.Add("ns::refined", parents=[asm, tb.Set("ns::b", members=["ns::b1", "ns::b2", "ns::b3"])])
    assert [(s.dtype_name, s.members) for s in a.sets] == [("ns::b", ("ns::b1", "ns::b2"))]
    assert a != b
    with pytest.raises(AssertionError, match="identical parents"):
        tb.Add("ns::refined", parents=[asm, tb.Set("ns::b", members=["ns::b1", "ns::b2"])])


@pytest.mark.parametrize("members, match", [((), "at least one"), (("ns::b1", "ns::b1"), "twice")])
def test_member_set_refuses_empty_and_repeats(members, match):
    with pytest.raises(AssertionError, match=match):
        TargetBuilder().Set("ns::b", members=members)


def test_one_member_set_per_set_type():
    tb = TargetBuilder()
    with pytest.raises(AssertionError, match="two member sets of one type"):
        tb.Add("ns::refined", parents=[tb.Set("ns::b", members=["ns::b1"]), tb.Set("ns::b", members=["ns::b2"])])


def test_pack_round_trips_through_add_all():
    tb = TargetBuilder()
    asm = tb.Add("ns::asm")
    tb.Add("ns::refined", parents=[asm, tb.Set("ns::b", members=["ns::b1", "ns::b2"])])
    tb.Add("ns::plain", parents=[asm])
    tb.Add("ns::joined", parents=[tb.Set("ns::b", members=["ns::b1"]), tb.Set("ns::c", members=["ns::c1"])])
    wire = tb.Pack()
    assert wire == [
        "ns::asm",
        {"type": "ns::refined", "parents": [0], "set": {"type": "ns::b", "members": ["ns::b1", "ns::b2"]}},
        {"type": "ns::plain", "parents": [0]},
        {"type": "ns::joined", "sets": [{"type": "ns::b", "members": ["ns::b1"]}, {"type": "ns::c", "members": ["ns::c1"]}]},
    ]
    again = TargetBuilder()
    again.AddAll(wire)
    assert again.resolve() == tb.resolve()


@pytest.mark.parametrize("call", [
    pytest.param(lambda tb: tb.Set("ns::b1", "ns::b2"), id="python-members-only"),
    pytest.param(lambda tb: tb.AddAll([{"type": "ns::t", "set": ["ns::b1", "ns::b2"]}]), id="wire-bare-list"),
    pytest.param(lambda tb: tb.AddAll([{"type": "ns::t", "set": {"members": ["ns::b1"]}}]), id="wire-no-type"),
])
def test_the_untyped_set_form_is_refused_with_the_typed_one(call):
    with pytest.raises(AssertionError, match=r"names its type, then its members"):
        call(TargetBuilder())


def test_add_all_refuses_both_set_keys():
    with pytest.raises(AssertionError, match="both"):
        TargetBuilder().AddAll([{"type": "ns::t", "set": {"type": "ns::b", "members": ["ns::b1"]}, "sets": []}])


def test_add_all_refuses_an_emptied_set():
    with pytest.raises(AssertionError, match="no members; pick at least one"):
        TargetBuilder().AddAll([{"type": "ns::t", "set": {"type": "ns::b", "members": []}}])
