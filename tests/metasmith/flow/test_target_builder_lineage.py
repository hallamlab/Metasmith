from __future__ import annotations

import pytest

from metasmith.agents import TargetBuilder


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

    p = tb.Add("ns::parent")
    tb.Add("ns::u", parents={p})
    with pytest.raises(AssertionError, match="identical parents"):
        tb.Add("ns::u", parents={p})


def test_namespace_format_enforced():
    tb = TargetBuilder()
    with pytest.raises(AssertionError, match="namespace::type_name"):
        tb.Add("no_namespace_separator")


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


@pytest.mark.parametrize("call, match", [
    pytest.param(lambda tb: tb.Set("ns::b1", "ns::b2"), r"names its type, then its members", id="python-members-only"),
    pytest.param(lambda tb: tb.AddAll([{"type": "ns::t", "set": ["ns::b1", "ns::b2"]}]), r"names its type, then its members", id="wire-bare-list"),
    pytest.param(lambda tb: tb.AddAll([{"type": "ns::t", "set": {"members": ["ns::b1"]}}]), r"names its type, then its members", id="wire-no-type"),
    pytest.param(lambda tb: tb.AddAll([{"type": "ns::t", "set": {"type": "ns::b", "members": ["ns::b1"]}, "sets": []}]), "both", id="wire-both-set-keys"),
    pytest.param(lambda tb: tb.AddAll([{"type": "ns::t", "set": {"type": "ns::b", "members": []}}]), "no members; pick at least one", id="wire-emptied-set"),
])
def test_a_malformed_set_form_is_refused(call, match):
    with pytest.raises(AssertionError, match=match):
        call(TargetBuilder())
