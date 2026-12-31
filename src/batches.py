"""Cut a dataset into a starting graph and a stream of batches.

Every event gets a number (seq) in time order: 0, 1, 2, ...
The graph at any moment is one continuous range of these numbers, so adding a
batch moves the end of the range and expiring old events moves its start.

Run this file directly to check the batches on both datasets:
    python src/batches.py
"""
from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import DATA_DIR, get_spark, load_events

SECONDS_PER_DAY = 24 * 60 * 60


@dataclass
class Batch:
    number: int
    added: DataFrame      # new events: src, dst, time
    expired: DataFrame    # old events that left the window: src, dst, time
    n_added: int
    n_expired: int


def prepare_events(events):
    """Drop messages people sent to themselves, number the rest, and cache them."""
    order = Window.orderBy("time", "src", "dst")
    return (
        events.where("src != dst")
        .withColumn("seq", F.row_number().over(order) - 1)
        .repartitionByRange(16, "seq")
        .sortWithinPartitions("seq")
        .cache()
    )


def load_numbered(spark, name):
    """prepare_events for a dataset, kept on disk so that it is only sorted once."""
    path = DATA_DIR / "prepared" / f"{name}.parquet"
    if not (path / "_SUCCESS").exists():
        prepare_events(load_events(spark, name)).write.mode("overwrite").parquet(str(path))
    return spark.read.parquet(str(path)).cache()


def make_batches(numbered, batch_size, window_days=None, start_fraction=0.6, max_batches=None):
    """Return (starting events, batches).

    numbered:     the table from prepare_events
    batch_size:   new events per batch; only the very last batch can be smaller
    window_days:  keep only events from the last N days (None = never delete)
    max_batches:  stop after this many batches (None = use all the data)
    """
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")
    total = numbered.count()
    start_end = int(total * start_fraction)
    if start_end < 1:
        raise ValueError("The starting graph would be empty")

    def events_between(low, high):
        return numbered.where((F.col("seq") >= low) & (F.col("seq") < high)).select("src", "dst", "time")

    def window_start(end):
        """Number of the oldest event still in the window when the graph ends at `end`."""
        if window_days is None:
            return 0
        newest = numbered.where(F.col("seq") == end - 1).first()["time"]
        cutoff = newest - window_days * SECONDS_PER_DAY
        return numbered.where(F.col("time") >= cutoff).agg(F.min("seq")).first()[0]

    first_low = window_start(start_end)

    def generate():
        low, high, number = first_low, start_end, 0
        while high < total and (max_batches is None or number < max_batches):
            new_high = min(high + batch_size, total)
            new_low = window_start(new_high)
            if new_low > high:
                raise ValueError(
                    f"Batch {number + 1} covers more time than the {window_days}-day window. "
                    "Use a longer window or a smaller batch."
                )
            number += 1
            yield Batch(
                number=number,
                added=events_between(high, new_high),
                expired=events_between(low, new_low),
                n_added=new_high - high,
                n_expired=new_low - low,
            )
            low, high = new_low, new_high

    return events_between(first_low, start_end), generate()


def main():
    spark = get_spark("check_batches")
    # (dataset, batch size, window in days)
    checks = [("wiki", 100_000, None), ("wiki", 100_000, 365), ("wiki", 1_000_000, 365),
              ("higgs", 10_000, None), ("higgs", 10_000, 2)]
    tables = {}
    for name, size, window in checks:
        if name not in tables:
            tables[name] = prepare_events(load_events(spark, name))
            print(f"\n{name}: {tables[name].count():,} events after removing self-messages")
        start, batches = make_batches(tables[name], size, window, max_batches=3)
        print(f"\n{name}, batch size {size:,}, window {window or 'none'}: start {start.count():,} events")
        for batch in batches:
            # Count the real rows as well, to prove the sizes are right.
            assert batch.added.count() == batch.n_added
            assert batch.expired.count() == batch.n_expired
            print(f"  batch {batch.number}: +{batch.n_added:,} added, -{batch.n_expired:,} expired")
    spark.stop()


if __name__ == "__main__":
    main()
