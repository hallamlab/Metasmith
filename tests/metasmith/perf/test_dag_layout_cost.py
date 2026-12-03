import json
import random
import time

from pathlib import Path

from metasmith.models.dag_layout import layout, measure


def _sparse_dag(seed, n):
    rng = random.Random(seed)
    names = [f"n{i}" for i in range(n)]
    edges = []
    for j in range(1, n):
        for _ in range(1 + (rng.random() < 0.8)):
            edges.append((names[rng.randrange(max(0, j - 12), j)], names[j]))
    return names, edges


def test_a_hundred_nodes_solve_inside_a_second():
    names, edges = _sparse_dag(100, 100)
    # the calling thread only: numpy's BLAS workers spin while idle, and
    # process_time counted that spin as up to 0.8s of layout
    t = time.thread_time()
    layout(names, edges)
    assert time.thread_time() - t <= 1.0


def test_the_geoquery_plan_lays_out_inside_a_second():
    # the graph plan.RenderDAG hands to layout: 73 fetch lanes (step, table)
    # between one normalise step and the aggregate and publish steps
    plan = json.loads((Path(__file__).parents[1] / "fixtures" / "geoquery_dag.json").read_text())
    t = time.thread_time()
    lay = layout(plan["nodes"], map(tuple, plan["edges"]), blocks=plan["blocks"])
    assert time.thread_time() - t <= 1.0
    assert measure(lay).crossings <= 100
