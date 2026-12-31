"""PageRank: full recompute and incremental update.

Each person has a rank and a residual. The residual is importance that has
arrived but has not been passed on yet. In every round, each person whose
residual is above the limit:

    1. adds the residual to their rank
    2. passes 85% of it on, split equally over the people they link to

When every residual is below the limit, we are done.

Full recompute starts with rank 0 and residual 0.15 for everyone.
The incremental version keeps the old ranks, and only creates residuals around
the edges that changed. Both use the same rounds and the same limit, so timing
one against the other is fair. When few links are active, both finish in plain
Python, because starting a Spark job takes longer than the work itself.

Ranks are kept undivided, so a new person does not shift every score. Use
normalized() to get scores that add up to 1.
"""
from pyspark.sql import functions as F

from common import fetch_rows, pick, to_table
from delta import save

DAMPING = 0.85
# Scores before dividing are at least 0.15, so this is under 1% of the smallest.
LIMIT = 1e-3
# With at most this many active links, plain Python is faster than Spark jobs.
SMALL = 200_000


def normalized(state):
    """Scores that add up to 1: id, score."""
    total = state.agg(F.sum("rank")).first()[0]
    return state.select("id", (F.col("rank") / total).alias("score"))


def _finish_small(out, state, active, limit):
    """Do rounds in plain Python while only a few links are involved.

    active: {person: residual} for everyone above the limit.
    Returns (rank changes, residual changes, rounds, pushes).

    Everyone's residual and number of links are loaded once at the start. Small
    residuals can add up to more than the limit, and the number of links tells
    us beforehand how much a lookup would bring back.
    """
    known, degree = {}, {}
    for v, residual, n in fetch_rows(state.select("id", "residual", "degree")):
        known[v], degree[v] = residual, n
    links, gain, change, now = {}, {}, {}, {}
    rounds = pushed = 0
    while active:
        if sum(degree[v] for v in active) > SMALL:
            break
        wanted = [v for v in active if v not in links]
        if wanted:
            # People close to the limit are likely to be next. Ask for as many of
            # them as fit, largest residual first.
            total = sum(degree[v] for v in wanted)
            soon = [v for v, residual in now.items()
                    if abs(residual) > limit / 10 and v not in links and v not in active]
            for v in sorted(soon, key=lambda v: -abs(now[v])):
                total += degree[v]
                if total > SMALL:
                    break
                wanted.append(v)
            links.update((v, []) for v in wanted)
            for src, dst in fetch_rows(pick(out, "src", wanted).select("src", "dst")):
                links[src].append(dst)
        touched = set()
        for v, residual in active.items():
            gain[v] = gain.get(v, 0.0) + residual
            change[v] = change.get(v, 0.0) - residual
        for v, residual in active.items():
            if links[v]:
                share = DAMPING * residual / len(links[v])
                for w in links[v]:
                    change[w] = change.get(w, 0.0) + share
                touched.update(links[v])
        rounds += 1
        pushed += len(active)
        now = {v: known[v] + change[v] for v in touched}
        active = {v: residual for v, residual in now.items() if abs(residual) > limit}
    return gain, change, rounds, pushed


def _run(edges, state, limit, max_rounds=500):
    """Pass residuals on until all are within the limit. Returns (state, stats)."""
    spark = edges.sparkSession
    out = edges.select("src", "dst")
    is_active = F.abs("residual") > limit
    rounds = pushed = 0
    while True:
        active = state.where(is_active)
        n_active, n_links = active.agg(F.count("*"), F.coalesce(F.sum("degree"), F.lit(0))).first()
        if n_active == 0:
            break
        if rounds >= max_rounds:
            raise RuntimeError(f"PageRank did not settle within {max_rounds} rounds")

        if n_active <= SMALL and n_links <= SMALL:
            start = {r["id"]: r["residual"] for r in active.select("id", "residual").collect()}
            gain, change, r, p = _finish_small(out, state, start, limit)
            if r:
                ids = list(change)
                update = to_table(spark, id=ids, gain=[gain.get(v, 0.0) for v in ids],
                                  change=[change[v] for v in ids])
                state = save(state.join(F.broadcast(update), "id", "left").select(
                    "id",
                    (F.col("rank") + F.coalesce("gain", F.lit(0.0))).alias("rank"),
                    (F.col("residual") + F.coalesce("change", F.lit(0.0))).alias("residual"),
                    "degree"))
                rounds += r
                pushed += p
                continue

        received = (
            out.join(F.broadcast(active.select(F.col("id").alias("src"),
                                               (DAMPING * F.col("residual") / F.col("degree")).alias("share"))
                                 .where("share IS NOT NULL")), "src")
            .groupBy(F.col("dst").alias("id")).agg(F.sum("share").alias("received"))
        )
        state = save(
            state.join(F.broadcast(received), "id", "left").select(
                "id",
                F.when(is_active, F.col("rank") + F.col("residual")).otherwise(F.col("rank")).alias("rank"),
                (F.when(is_active, 0.0).otherwise(F.col("residual"))
                 + F.coalesce("received", F.lit(0.0))).alias("residual"),
                "degree",
            )
        )
        rounds += 1
        pushed += n_active
    return state, {"rounds": rounds, "pushes": pushed}


def full_pagerank(edges, vertices, limit=LIMIT):
    """Compute PageRank from zero.

    Returns (state, stats). state = id, rank, residual, degree (number of links).
    """
    degree = edges.groupBy(F.col("src").alias("id")).agg(F.count("*").alias("degree"))
    start = save(vertices.join(F.broadcast(degree), "id", "left").select(
        "id", F.lit(0.0).alias("rank"), F.lit(1 - DAMPING).alias("residual"),
        F.coalesce("degree", F.lit(0)).alias("degree")))
    return _run(edges, start, limit)


def update_pagerank(edges, state, inserted, deleted, limit=LIMIT):
    """Update the state after a batch. Returns (state, stats).

    edges is the graph after the batch; inserted and deleted are the pairs that
    appeared and disappeared (src, dst).

    If someone's links changed, each person they linked to was getting
    rank / old number of links, and should now get rank / new number of links.
    The differences become residuals, and the usual rounds spread them.
    """
    ends = inserted.select(F.col("src").alias("id")).union(inserted.select("dst")).distinct()
    new = ends.join(state, "id", "left_anti").select(
        "id", F.lit(0.0).alias("rank"), F.lit(1 - DAMPING).alias("residual"), F.lit(0).alias("degree"))
    state = state.unionByName(new)

    net = (inserted.select("src", F.lit(1).alias("n")).union(deleted.select("src", F.lit(-1).alias("n")))
           .groupBy(F.col("src").alias("id")).agg(F.sum("n").alias("net")))
    changed = F.broadcast(save(
        state.join(F.broadcast(net), "id")
        .withColumn("new_degree", F.col("degree") + F.col("net"))
        .select(F.col("id").alias("src"), "new_degree",
                # Share per link before and after the batch.
                F.expr("if(new_degree > 0, rank / new_degree, 0D)").alias("after"),
                F.expr("if(degree > 0, rank / degree, 0D)").alias("before"))
    ))
    # Links after the batch gain (after - before). Inserted links did not get
    # "before", so give it back. Deleted links lose "before".
    difference = (
        edges.select("src", "dst").join(changed, "src").select("dst", (F.col("after") - F.col("before")).alias("d"))
        .union(inserted.join(changed, "src").select("dst", F.col("before").alias("d")))
        .union(deleted.join(changed, "src").select("dst", (-F.col("before")).alias("d")))
        .groupBy(F.col("dst").alias("id")).agg((DAMPING * F.sum("d")).alias("d"))
    )
    state = save(
        state.join(F.broadcast(difference), "id", "left")
        .join(F.broadcast(changed.select(F.col("src").alias("id"), "new_degree")), "id", "left")
        .select("id", "rank", (F.col("residual") + F.coalesce("d", F.lit(0.0))).alias("residual"),
                F.coalesce("new_degree", "degree").alias("degree")))
    return _run(edges, state, limit)
