"""Live demo: the same code driven by Spark Structured Streaming.

The experiments replay batches in a loop, so that sizes and timings are exact.
Here Spark watches a folder instead, and calls us whenever a new file arrives.

    python src/stream_demo.py
"""
import tempfile
from pathlib import Path

from pyspark.sql import functions as F

from batches import load_numbered, make_batches
from common import get_spark
from components import start_components, update_components
from delta import DeltaGraph, save
from pagerank import full_pagerank, normalized, update_pagerank

SCHEMA = "src LONG, dst LONG, time LONG, change INT"


def main(n_batches=5):
    spark = get_spark("stream_demo")
    start, batches = make_batches(load_numbered(spark, "higgs"), 1_000, window_days=2, max_batches=n_batches)
    graph = DeltaGraph(start)
    people = save(graph.vertices())
    ranks, _ = full_pagerank(graph.edges(), people)
    state = {"ranks": ranks, "comps": start_components(graph.edges(), people), "seen": 0}
    print(f"Starting graph: {people.count():,} people")

    def process(events, number):
        """Spark calls this for every new file."""
        events = save(events)
        inserted, deleted = graph.apply(events.where("change = 1"), events.where("change = -1"))
        edges = graph.edges()
        state["ranks"], _ = update_pagerank(edges, state["ranks"], inserted, deleted)
        state["comps"], _ = update_components(edges, state["comps"], inserted, deleted)
        state["seen"] += 1
        top = [r["id"] for r in normalized(state["ranks"]).orderBy(F.desc("score")).limit(3).collect()]
        groups = state["comps"].select("component").distinct().count()
        print(f"file {number + 1}: +{inserted.count()} links, -{deleted.count()} links, "
              f"{groups:,} groups, most important people: {top}", flush=True)

    with tempfile.TemporaryDirectory() as folder:
        inbox = Path(folder) / "inbox"
        for batch in batches:
            (batch.added.withColumn("change", F.lit(1))
             .unionByName(batch.expired.withColumn("change", F.lit(-1)))
             .coalesce(1).write.mode("append").parquet(str(inbox)))
        query = (
            spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).parquet(str(inbox))
            .writeStream.foreachBatch(process)
            .option("checkpointLocation", str(Path(folder) / "checkpoint"))
            .trigger(availableNow=True).start()
        )
        query.awaitTermination()
    assert state["seen"] == n_batches
    spark.stop()


if __name__ == "__main__":
    main()
