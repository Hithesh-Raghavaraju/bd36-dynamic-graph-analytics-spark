"""Check the delta layer against a graph kept in plain Python.

Run: python tests/test_delta.py
"""
import random
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from common import get_spark
from delta import DeltaGraph

SCHEMA = "src LONG, dst LONG, time LONG"


def main():
    spark = get_spark("test_delta", partitions=2)
    rng = random.Random(36)
    table = lambda events: spark.createDataFrame(events, SCHEMA)
    pairs = lambda t: {(r["src"], r["dst"]) for r in t.collect()}

    for compact_at in (0.05, 100):  # compact often, and never
        live = [(rng.randrange(12), rng.randrange(12), 0) for _ in range(150)]
        graph = DeltaGraph(table(live), compact_at)
        for step in range(6):
            before = Counter(e[:2] for e in live)
            added = [(rng.randrange(14), rng.randrange(14), step) for _ in range(20)]
            expired, live = live[:35], live[35:] + added
            inserted, deleted = graph.apply(table(added), table(expired))
            after = Counter(e[:2] for e in live)
            assert {(r["src"], r["dst"]): r["cnt"] for r in graph.edges().collect()} == dict(after)
            assert pairs(inserted) == set(after) - set(before)
            assert pairs(deleted) == set(before) - set(after)
            assert {r["id"] for r in graph.vertices().collect()} == {v for e in after for v in e}
        assert (graph.compactions > 0) == (compact_at < 1)
        print(f"ok: 6 batches, {graph.compactions} compactions")

    try:
        graph.apply(table([]), table([(99, 98, 0)]))
    except ValueError as error:
        print("ok: refused -", error)
    else:
        raise AssertionError("expected a ValueError")
    print("All delta tests passed")
    spark.stop()


if __name__ == "__main__":
    main()
