
import pytest

from metasmith.models.dag_layout import measure, repeat_motifs
from metasmith.models.dag_renderer import DagMode, NodeKind

from tests.metasmith.fixtures import load_dag


@pytest.fixture(scope="module")
def dag():
    return load_dag()


def test_the_drawing_does_not_get_more_expensive(dag):
    # Release drew this graph in 549 rail rows, 14 lanes and 242 crossings.
    # The row order is proven shortest under the step blocks; the columns are
    # not proven, so a solver change can move those either way.
    m = measure(dag.layout())
    assert m.optimal
    assert m.length <= 457
    assert m.width <= 7
    assert m.crossings <= 11
    assert m.hlen <= 96
    assert m.bends == 0
    assert m.congruent >= 3


@pytest.mark.parametrize("mode", [DagMode.PLAIN, DagMode.COLLAPSED, DagMode.STEPS])
def test_every_step_has_its_own_outputs_directly_below_it(mode):
    r = load_dag(mode=mode)
    nodes, edges = r._graph()
    lay = r.layout()
    producers = {}
    for src, dst in edges:
        producers.setdefault(dst, set()).add(src)
    for step, kind in nodes.items():
        if kind is not NodeKind.TRANSFORM:
            continue
        own = [n for n, k in nodes.items()
               if k is not NodeKind.TRANSFORM and producers.get(n) == {step}]
        rows = sorted(lay.row[n] for n in own)
        assert rows == list(range(lay.row[step] + 1, lay.row[step] + 1 + len(own))), step


BINNERS = ("comebin", "semibin2", "metabat2")


def _binner_motif(lay):
    return next(
        m for m in repeat_motifs(lay)
        if all(any(n.endswith(f" {b}") for n in m.heads) for b in BINNERS)
    )


def test_the_three_blocks_emit_their_children_in_the_same_order(dag):
    lay = dag.layout()
    m = _binner_motif(lay)
    assert len(m.heads) == 3, m.heads
    orders = {tuple(m.twin[x] for x in sorted(b, key=lay.row.__getitem__)) for b in m.blocks}
    assert len(orders) == 1, orders
