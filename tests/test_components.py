"""Check connected components against plain Python and GraphFrames.

Run: python tests/test_components.py [full] [updates]
"""
import random
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import toy_graph
from common import get_spark
from components import full_components, start_components, update_components


def as_dict(table):
    rows = table.collect()
    result = {r["id"]: r["component"] for r in rows}
    assert len(result) == len(rows), "someone appears twice"
    return result


def test_full(spark, edge_table, vertex_table):
    from graphframes import GraphFrame

    spark.sparkContext.setCheckpointDir(tempfile.mkdtemp())
    rng = random.Random(36)
    chain = {(i, i + 1) for i in range(40)}
    graphs = {
        "toy graph": (set(toy_graph.START), set(range(1, 10))),
        "random graph": ({(rng.randrange(60), rng.randrange(60)) for _ in range(35)}, set(range(60))),
        "long chain": (chain, set(range(41))),
    }
    for name, (edges, vertices) in graphs.items():
        expected = toy_graph.components(edges, vertices)
        # small=0 forces the Spark path; the default uses plain Python here.
        for small in (0, 1000):
            assert as_dict(full_components(edge_table(edges), vertex_table(vertices), small)) == expected
        print(f"ok: full components, {name}")
        if name == "random graph":
            theirs = as_dict(GraphFrame(vertex_table(vertices), edge_table(edges)).connectedComponents()
                             .select("id", "component"))
            same = {(expected[v], theirs[v]) for v in vertices}
            assert len(same) == len(set(expected.values())) == len(set(theirs.values()))
            print("ok: same groups as GraphFrames")


def check_tree(state, edges):
    """Parents must be real neighbours and must lead to one root per component."""
    rows = {r["id"]: (r["component"], r["parent"]) for r in state.collect()}
    roots = {}
    for v, (component, parent) in rows.items():
        steps = 0
        while parent is not None:
            assert (v, parent) in edges or (parent, v) in edges, f"no edge {v}-{parent}"
            v, parent = parent, rows[parent][1]
            steps += 1
            assert steps <= len(rows), "the parents go round in a circle"
        assert roots.setdefault(component, v) == v, f"two roots in component {component}"


def replay(spark, edge_table, vertex_table, edges, vertices, steps, small, text):
    """Apply every step and compare with plain Python after each one."""
    empty = spark.createDataFrame([], "src LONG, dst LONG")
    state = start_components(edge_table(edges), vertex_table(vertices), small)
    check_tree(state, edges)
    totals = {}
    for inserted, deleted in steps:
        edges = (edges | inserted) - deleted
        vertices = vertices | {v for e in inserted for v in e}
        state, stats = update_components(
            edge_table(edges) if edges else empty, state,
            edge_table(inserted) if inserted else empty, edge_table(deleted) if deleted else empty, small)
        assert as_dict(state) == toy_graph.components(edges, vertices), (text, inserted, deleted)
        check_tree(state, edges)
        totals = {k: totals.get(k, 0) + v for k, v in stats.items()}
    print(f"ok: {text}, {len(steps)} steps, {totals}")
    return totals


def random_steps(rng, edges, people, n_steps, size):
    """Random inserts and deletes; people can be new, and names can be smaller than before."""
    edges, steps = set(edges), []
    for _ in range(n_steps):
        deleted = set(rng.sample(sorted(edges), min(size, len(edges))))
        inserted = {(rng.randrange(people), rng.randrange(people)) for _ in range(size)}
        inserted = {e for e in inserted if e[0] != e[1]} - edges
        edges = (edges | inserted) - deleted
        steps.append((inserted, deleted))
    return steps


def test_updates(spark, edge_table, vertex_table):
    steps = [(set(ins), set(dele)) for _, ins, dele, _ in toy_graph.STEPS]
    replay(spark, edge_table, vertex_table, set(toy_graph.START), set(range(1, 10)), steps, 1000, "toy graph")
    rng = random.Random(7)
    start = {(rng.randrange(20, 60), rng.randrange(20, 60)) for _ in range(38)}
    start = {e for e in start if e[0] != e[1]}
    totals = replay(spark, edge_table, vertex_table, start, {v for e in start for v in e},
                    random_steps(rng, start, 60, 10, 6), 1000, "random changes")
    assert totals["split_off"] and totals["tree_edges_cut"] and not totals["fallback"]
    totals = replay(spark, edge_table, vertex_table, start, {v for e in start for v in e},
                    random_steps(rng, start, 60, 2, 6), 3, "fallback to recompute")
    assert totals["fallback"]


def main():
    parts = {"full": test_full, "updates": test_updates}
    chosen = sys.argv[1:] or list(parts)
    spark = get_spark("test_components", partitions=2)
    edge_table = lambda edges: spark.createDataFrame(sorted(edges), "src LONG, dst LONG")
    vertex_table = lambda vs: spark.createDataFrame([(v,) for v in sorted(vs)], "id LONG")
    for name in chosen:
        parts[name](spark, edge_table, vertex_table)
    print("Component tests passed:", ", ".join(chosen))
    spark.stop()


if __name__ == "__main__":
    main()
