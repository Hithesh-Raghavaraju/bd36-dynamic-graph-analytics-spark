"""Check the batch maker on small made-up data.

Run: python tests/test_batches.py
"""
import random
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from batches import SECONDS_PER_DAY, make_batches, prepare_events
from common import get_spark


def rows(table):
    return Counter((r["src"], r["dst"], r["time"]) for r in table.collect())


def check(numbered, expected_events, batch_size, window_days):
    """Replay every batch and compare with a graph worked out in plain Python."""
    start_end = int(len(expected_events) * 0.6)

    def expected_graph(end):
        events = expected_events[:end]
        if window_days is not None:
            cutoff = events[-1][2] - window_days * SECONDS_PER_DAY
            events = [e for e in events if e[2] >= cutoff]
        return Counter(events)

    start, batches = make_batches(numbered, batch_size, window_days)
    graph = rows(start)
    assert graph == expected_graph(start_end)

    end, expired_total = start_end, 0
    for batch in batches:
        added, expired = rows(batch.added), rows(batch.expired)
        assert sum(added.values()) == batch.n_added
        assert sum(expired.values()) == batch.n_expired
        assert not expired - graph, "expired an event that was not in the graph"
        end += batch.n_added
        assert batch.n_added == batch_size or end == len(expected_events)
        graph = graph + added - expired
        assert graph == expected_graph(end)
        expired_total += batch.n_expired
    assert end == len(expected_events), "some events were never used"
    assert (expired_total > 0) == (window_days is not None)


def main():
    spark = get_spark("test_batches", partitions=2)
    rng = random.Random(36)
    # Few people and few distinct times, so repeats, ties and self-messages all occur.
    events = [(rng.randrange(8), rng.randrange(8), rng.randrange(40) * SECONDS_PER_DAY // 2)
              for _ in range(200)]
    table = spark.createDataFrame(events, "src LONG, dst LONG, time LONG")
    numbered = prepare_events(table)
    expected = sorted((e for e in events if e[0] != e[1]), key=lambda e: (e[2], e[0], e[1]))
    assert numbered.count() == len(expected) < len(events)

    for batch_size, window_days in [(10, None), (7, None), (10, 5), (7, 5)]:
        check(numbered, expected, batch_size, window_days)
        print(f"ok: batch size {batch_size}, window {window_days}")

    # A batch that covers more time than the window must be refused.
    try:
        list(make_batches(numbered, 1000, window_days=1)[1])
    except ValueError as error:
        print("ok: refused -", error)
    else:
        raise AssertionError("expected a ValueError")
    print("All batch tests passed")
    spark.stop()


if __name__ == "__main__":
    main()
