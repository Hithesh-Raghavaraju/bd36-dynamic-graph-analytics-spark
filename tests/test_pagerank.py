"""Check PageRank against the plain-Python version.

Run: python tests/test_pagerank.py
"""
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import pagerank
import toy_graph
from common import get_spark
from pagerank import full_pagerank, normalized, update_pagerank

LIMIT = 1e-6


def check(state, edges, vertices, text):
    scores = {r["id"]: r["score"] for r in normalized(state).collect()}
    expected = toy_graph.pagerank(edges, vertices)
    assert scores.keys() == expected.keys(), text
    error = sum(abs(scores[v] - expected[v]) for v in expected)
    assert error < 1e-4, f"{text}: error {error}"
    print(f"ok: {text} (error {error:.1e})")


def main():
    spark = get_spark("test_pagerank", partitions=2)
    edge_table = lambda edges: spark.createDataFrame(sorted(edges), "src LONG, dst LONG")
    vertex_table = lambda vs: spark.createDataFrame([(v,) for v in sorted(vs)], "id LONG")

    rng = random.Random(36)
    vertices = set(range(30))
    graphs = {
        "toy graph": (set(toy_graph.START), set(range(1, 10))),
        "random graph": ({(rng.randrange(30), rng.randrange(30)) for _ in range(90)}, vertices),
    }
    for name, (edges, vertices) in graphs.items():
        state, _ = full_pagerank(edge_table(edges), vertex_table(vertices), LIMIT)
        check(state, edges, vertices, f"full PageRank, {name}")

    # Replay random inserts and deletes, never starting again from zero.
    edges, vertices = graphs["random graph"]
    # 0 forces Spark for every round, 25 switches between Spark and plain Python.
    for small in (0, 25):
        pagerank.SMALL = small
        state, _ = full_pagerank(edge_table(edges), vertex_table(vertices), 1e-5)
        check(state, edges, vertices, f"full PageRank, small={small}")
    for step, small in enumerate((25, 0, 200_000, 200_000, 200_000)):
        pagerank.SMALL = small
        deleted = set(rng.sample(sorted(edges), 12))
        # Person 0 loses every link, then gains some again in the next step.
        if step == 2:
            deleted |= {e for e in edges if e[0] == 0}
        inserted = {(rng.randrange(33), rng.randrange(33)) for _ in range(12)} - edges
        if step == 2:
            inserted = {e for e in inserted if e[0] != 0}
        edges = (edges | inserted) - deleted
        vertices = vertices | {v for e in inserted for v in e}
        state, _ = update_pagerank(edge_table(edges), state, edge_table(inserted), edge_table(deleted), LIMIT)
        check(state, edges, vertices, f"incremental, step {step + 1}")
    print("All PageRank tests passed")
    spark.stop()


if __name__ == "__main__":
    main()
