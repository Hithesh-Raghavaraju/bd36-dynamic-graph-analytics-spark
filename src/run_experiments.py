"""Time incremental updates against full recomputes, and check the answers.

    python src/run_experiments.py                 everything (about an hour)
    python src/run_experiments.py wiki 365        one dataset and window
    python src/run_experiments.py wiki none 1000  one batch size only

After every batch, both the incremental and the full version run on the same
graph. One row per batch goes to results/<dataset>_<window>.csv.
"""
import csv
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

from batches import load_numbered, make_batches
from common import get_spark
from components import full_components, start_components, update_components
from delta import DeltaGraph, save
from pagerank import full_pagerank, normalized, update_pagerank

RESULTS = Path(__file__).resolve().parent.parent / "results"
BATCHES = 3  # per batch size; Wiki-talk has only 2 full batches of 1,000,000

# (dataset, window in days or None for insert-only, batch sizes)
EXPERIMENTS = [
    ("wiki", 365, [1_000, 10_000, 100_000, 1_000_000]),
    ("wiki", None, [1_000, 10_000, 100_000, 1_000_000]),
    ("higgs", 2, [1_000, 10_000]),
    ("higgs", None, [1_000, 10_000]),
]


def timed(work):
    """Run work() and return (its result, seconds)."""
    # perf_counter never jumps; the normal clock does in Ubuntu under Windows.
    start = time.perf_counter()
    result = work()
    return result, time.perf_counter() - start


def compare_pagerank(a, b):
    """(sum of score differences, how many of the top 100 agree)."""
    a, b = save(normalized(a)), save(normalized(b))
    error = (a.join(b.withColumnRenamed("score", "other"), "id")
             .agg(F.sum(F.abs(F.col("score") - F.col("other")))).first()[0])
    top = lambda t: {r["id"] for r in t.orderBy(F.desc("score"), "id").limit(100).collect()}
    return error, len(top(a) & top(b))


def count_mismatches(a, b):
    """How many people are in a different component."""
    both = a.join(b.withColumnRenamed("component", "other"), "id", "full")
    return both.where("NOT (component <=> other)").count()


def run_batch(graph, ranks, comps, batch):
    """Process one batch both ways. Returns (ranks, comps, row of results)."""
    # Load the batch first, so reading it is not part of the timing.
    added, expired = save(batch.added), save(batch.expired)
    (inserted, deleted), apply_s = timed(lambda: graph.apply(added, expired))
    edges, n_edges = graph.edges(), graph.edges().count()

    (ranks, pr), pr_inc_s = timed(lambda: update_pagerank(edges, ranks, inserted, deleted))
    (comps, cc), cc_inc_s = timed(lambda: update_components(edges, comps, inserted, deleted))

    people = save(comps.select("id"))
    (full_ranks, pr_full), pr_full_s = timed(lambda: full_pagerank(edges, people))
    full_comps, cc_full_s = timed(lambda: full_components(edges, people))

    error, top100 = compare_pagerank(ranks, full_ranks)
    return ranks, comps, {
        "batch": batch.number, "added": batch.n_added, "expired": batch.n_expired,
        "inserted_pairs": inserted.count(), "deleted_pairs": deleted.count(),
        "people": people.count(), "edges": n_edges,
        "apply_s": round(apply_s, 3),
        "pr_inc_s": round(pr_inc_s, 3), "pr_full_s": round(pr_full_s, 3),
        "cc_inc_s": round(cc_inc_s, 3), "cc_full_s": round(cc_full_s, 3),
        "pr_inc_pushes": pr["pushes"], "pr_full_pushes": pr_full["pushes"],
        "pr_l1_error": error, "pr_top100": top100,
        "cc_mismatches": count_mismatches(comps, full_comps),
        "tree_edges_cut": cc["tree_edges_cut"], "cc_affected": cc["affected"],
        "cc_split_off": cc["split_off"], "cc_fallback": cc["fallback"],
    }


def run(spark, dataset, window, sizes):
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / f"{dataset}_{'insert_only' if window is None else f'window_{window}d'}.csv"
    events = load_numbered(spark, dataset)
    start, _ = make_batches(events, sizes[0], window)
    start = save(start)
    graph = DeltaGraph(start)
    people = save(graph.vertices())
    start_ranks, _ = full_pagerank(graph.edges(), people)
    start_comps = start_components(graph.edges(), people)

    # Spark's first runs are slow. Process one batch and throw the result away.
    _, batches = make_batches(events, 1_000, window, max_batches=1)
    run_batch(graph, start_ranks, start_comps, next(batches))

    rows = []
    for size in sizes:
        graph, ranks, comps = DeltaGraph(start), start_ranks, start_comps
        _, batches = make_batches(events, size, window, max_batches=BATCHES)
        for batch in batches:
            if batch.n_added < size:
                break  # only full batches count
            ranks, comps, row = run_batch(graph, ranks, comps, batch)
            rows.append({"dataset": dataset, "window_days": window or "none", "batch_size": size, **row})
            print(f"{dataset} window={window} size={size:,} batch {batch.number}: apply {row['apply_s']:.1f}s | "
                  f"PageRank {row['pr_inc_s']:.1f}s vs {row['pr_full_s']:.1f}s, error {row['pr_l1_error']:.1e} | "
                  f"components {row['cc_inc_s']:.1f}s vs {row['cc_full_s']:.1f}s, "
                  f"mismatches {row['cc_mismatches']}", flush=True)
            # Let Spark free tables from earlier batches, outside the timing.
            spark.sparkContext._jvm.System.gc()
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print("saved", path.name, flush=True)


def main():
    chosen = EXPERIMENTS
    if len(sys.argv) > 1:
        dataset = sys.argv[1]
        window = None if len(sys.argv) < 3 or sys.argv[2] == "none" else int(sys.argv[2])
        sizes = [int(s) for s in sys.argv[3:]]
        chosen = [(d, w, sizes or s) for d, w, s in EXPERIMENTS if (d, w) == (dataset, window)]
        if not chosen:
            sys.exit("Choose from: " + ", ".join(f"{d} {w or 'none'}" for d, w, _ in EXPERIMENTS))
    for dataset, window, sizes in chosen:
        spark = get_spark(f"{dataset}_{window}")
        run(spark, dataset, window, sizes)
        spark.stop()


if __name__ == "__main__":
    main()
