"""Compare with GraphFrames, and measure where the PageRank time goes.

    python src/run_baseline.py          everything
    python src/run_baseline.py tiny     only the tiny graph (a quick check)

Every batch is processed by our incremental version, our full version and, for
batches of 1,000, by GraphFrames, all on the same graph. One row per batch goes
to results/baseline.csv.

The time of each PageRank run is split into four parts:

    load_s    copying every person's residual and degree from Spark to Python
    links_s   looking up the links of active people
    python_s  the rounds in plain Python
    spark_s   everything else, which is Spark jobs

The tiny graph has almost no data, so its time is close to the fixed cost of
starting Spark jobs.
"""
import csv
import sys
import tempfile
import time

from graphframes import GraphFrame
from pyspark.sql import functions as F

import pagerank
from batches import load_numbered, make_batches
from common import get_spark
from components import full_components, start_components, update_components
from delta import DeltaGraph, save
from run_experiments import RESULTS, compare_pagerank, count_mismatches, timed

# (name, dataset, window in days, batch sizes)
GRAPHS = [
    ("tiny", "higgs", None, [10]),
    ("higgs", "higgs", 2, [1_000, 10_000]),
    ("higgs", "higgs", None, [1_000, 10_000]),
    ("wiki", "wiki", 365, [1_000, 10_000]),
    ("wiki", "wiki", None, [1_000, 10_000]),
]
TINY_EVENTS = 2_000
BATCHES = 3
GRAPHFRAMES_SIZE = 1_000


class Split:
    """Times the parts of a PageRank run by wrapping the functions it calls."""

    def __init__(self, spark):
        self._reset()
        self.scheduler = spark.sparkContext._jsc.sc().dagScheduler()
        self.fetch, self.small = pagerank.fetch_rows, pagerank._finish_small
        pagerank.fetch_rows, pagerank._finish_small = self._fetch, self._small

    def _reset(self):
        self.parts = {"load": 0.0, "links": 0.0, "small": 0.0}

    def _fetch(self, table):
        part = "load" if "residual" in table.columns else "links"
        rows, seconds = timed(lambda: self.fetch(table))
        self.parts[part] += seconds
        return rows

    def _small(self, *args):
        result, seconds = timed(lambda: self.small(*args))
        self.parts["small"] += seconds
        return result

    def run(self, prefix, work):
        self._reset()
        jobs = self.scheduler.numTotalJobs()
        (state, _), total = timed(work)
        p = self.parts
        return state, {
            f"{prefix}_s": total, f"{prefix}_load_s": p["load"], f"{prefix}_links_s": p["links"],
            f"{prefix}_python_s": p["small"] - p["load"] - p["links"],
            f"{prefix}_spark_s": total - p["small"], f"{prefix}_jobs": self.scheduler.numTotalJobs() - jobs}


def run_graphframes(spark, edges, people, ranks, comps):
    """GraphFrames on the same graph: times, and agreement with our full version."""
    kept = set(spark.sparkContext._jsc.getPersistentRDDs().keySet())
    graph = GraphFrame(people, edges.select("src", "dst"))
    gf_ranks, pr_s = timed(lambda: save(
        graph.pageRank(resetProbability=1 - pagerank.DAMPING, tol=pagerank.LIMIT)
        .vertices.select("id", F.col("pagerank").alias("rank"))))
    gf_comps, cc_s = timed(lambda: save(graph.connectedComponents().select("id", "component")))
    error, top100 = compare_pagerank(gf_ranks, ranks)
    # Name each GraphFrames group after its smallest member, as we do.
    smallest = gf_comps.groupBy("component").agg(F.min("id").alias("smallest"))
    named = gf_comps.join(smallest, "component").select("id", F.col("smallest").alias("component"))
    row = {"gf_pr_s": pr_s, "gf_cc_s": cc_s, "gf_pr_l1": error, "gf_pr_top100": top100,
           "gf_cc_mismatches": count_mismatches(named, comps)}
    # Free what GraphFrames cached, so that it does not slow down later batches.
    cached = spark.sparkContext._jsc.getPersistentRDDs()
    for key in set(cached.keySet()) - kept:
        cached[key].unpersist()
    return row


def run_graph(spark, split, name, dataset, window, sizes):
    events = load_numbered(spark, dataset)
    if name == "tiny":
        events = events.where(F.col("seq") < TINY_EVENTS).cache()
    rows = []
    for size in sizes:
        start, batches = make_batches(events, size, window, max_batches=BATCHES + 1)
        graph = DeltaGraph(start)
        people = save(graph.vertices())
        ranks, _ = pagerank.full_pagerank(graph.edges(), people)
        comps = start_components(graph.edges(), people)
        for batch in batches:
            added, expired = save(batch.added), save(batch.expired)
            (inserted, deleted), apply_s = timed(lambda: graph.apply(added, expired))
            edges = graph.edges()
            n_edges = edges.count()
            ranks, inc = split.run("inc", lambda: pagerank.update_pagerank(edges, ranks, inserted, deleted))
            (comps, _), cc_inc_s = timed(lambda: update_components(edges, comps, inserted, deleted))
            people = save(comps.select("id"))
            full_ranks, full = split.run("full", lambda: pagerank.full_pagerank(edges, people))
            full_comps, cc_full_s = timed(lambda: full_components(edges, people))
            assert count_mismatches(comps, full_comps) == 0
            row = {"graph": name, "window_days": window or "none", "batch_size": size, "batch": batch.number - 1,
                   "people": people.count(), "edges": n_edges, "apply_s": apply_s, **inc, **full,
                   "cc_inc_s": cc_inc_s, "cc_full_s": cc_full_s,
                   "gf_pr_s": "", "gf_cc_s": "", "gf_pr_l1": "", "gf_pr_top100": "", "gf_cc_mismatches": ""}
            if size == GRAPHFRAMES_SIZE:
                row.update(run_graphframes(spark, edges, people, full_ranks, full_comps))
            row = {k: round(v, 3) if k.endswith("_s") and v != "" else v for k, v in row.items()}
            note = " (warm-up, not saved)" if batch.number == 1 else ""
            print(f"{time.strftime('%H:%M:%S')} {row}{note}", flush=True)
            if batch.number > 1:
                rows.append(row)
            spark.sparkContext._jvm.System.gc()
    return rows


def main():
    chosen = [g for g in GRAPHS if len(sys.argv) < 2 or g[0] == sys.argv[1]]
    rows = []
    for graph in chosen:
        spark = get_spark("baseline")
        with tempfile.TemporaryDirectory() as folder:
            spark.sparkContext.setCheckpointDir(folder)
            split = Split(spark)
            rows += run_graph(spark, split, *graph)
            pagerank.fetch_rows, pagerank._finish_small = split.fetch, split.small
            spark.stop()
        if len(sys.argv) < 2:
            with open(RESULTS / "baseline.csv", "w", newline="") as f:
                writer = csv.DictWriter(f, rows[0].keys(), lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)


if __name__ == "__main__":
    main()
