"""The delta layer: a graph that accepts batches of inserts and deletes.

Spark tables cannot be edited. Rebuilding the whole edge table for every batch
would be slow, so the graph is stored in two parts:

    base     the big edge table, cached and left alone
    changes  a small table with the new count of every pair touched since then

Reading the graph = base, minus the pairs listed in changes, plus changes.
When changes grows too big it is folded into a new base ("compaction").

A pair can have many messages. cnt says how many are in the graph now, and the
edge only disappears when cnt reaches 0.
"""
from pyspark import StorageLevel
from pyspark.sql import functions as F

EDGE = ["src", "dst"]


def save(table):
    """Compute a table now and forget how it was made.

    Without this, Spark's plan would grow with every batch and slow down.
    Joining two tables end to end (union) also adds up their pieces, so the
    number of pieces is kept to the normal amount.
    """
    pieces = int(table.sparkSession.conf.get("spark.sql.shuffle.partitions"))
    return table.coalesce(pieces).localCheckpoint(eager=True)


class DeltaGraph:
    def __init__(self, events, compact_at=0.2):
        """events: the starting (src, dst, time) rows.
        compact_at: fold changes into base when they exceed this share of it."""
        self.compact_at = compact_at
        self.compactions = 0
        self._set_base(events.groupBy(*EDGE).agg(F.count("*").alias("cnt")))

    def _set_base(self, edges):
        # Partitioned by src: edges of one person stay together.
        pieces = int(edges.sparkSession.conf.get("spark.sql.shuffle.partitions"))
        base = edges.repartition(pieces, "src").persist(StorageLevel.MEMORY_AND_DISK)
        self.base_size = base.count()
        old = getattr(self, "base", None)
        self.base = base
        self.changes = None
        self.changes_size = 0
        self._refresh()
        if old is not None:
            old.unpersist()

    def _refresh(self):
        """Combine base and changes. Spark keeps the result after its first use."""
        old = getattr(self, "current", None)
        if self.changes is None:
            self.current = self.base
        else:
            untouched = self.base.join(F.broadcast(self.changes.select(*EDGE)), EDGE, "left_anti")
            self.current = (untouched.unionByName(self.changes.where("cnt > 0"))
                            .coalesce(self.base.rdd.getNumPartitions()).persist(StorageLevel.MEMORY_AND_DISK))
        if old is not None and old is not self.base:
            old.unpersist()

    def edges(self):
        """The graph right now: src, dst, cnt. Valid until the next batch."""
        return self.current

    def vertices(self):
        """Everyone who has at least one edge right now: id."""
        edges = self.edges()
        return edges.select(F.col("src").alias("id")).union(edges.select("dst")).distinct()

    def apply(self, added, expired):
        """Apply one batch of events.

        Returns (inserted, deleted): the pairs that appeared and disappeared.
        A pair that only changed its count is in neither.
        """
        net = (
            added.select(*EDGE, F.lit(1).alias("n"))
            .unionByName(expired.select(*EDGE, F.lit(-1).alias("n")))
            .groupBy(*EDGE).agg(F.sum("n").alias("net"))
            .where("net != 0")
        )
        net = save(net)
        # Current count of just the touched pairs.
        old = self.edges().join(F.broadcast(net.select(*EDGE)), EDGE, "left_semi")
        touched = save(
            net.join(old, EDGE, "left")
            .select(*EDGE,
                    F.coalesce("cnt", F.lit(0)).alias("before"),
                    (F.coalesce("cnt", F.lit(0)) + F.col("net")).alias("cnt"))
        )
        if touched.where("cnt < 0").limit(1).count():
            raise ValueError("The batch expires events that are not in the graph")

        inserted = touched.where("before = 0 AND cnt > 0").select(*EDGE)
        deleted = touched.where("before > 0 AND cnt = 0").select(*EDGE)

        latest = touched.select(*EDGE, "cnt")
        if self.changes is not None:
            earlier = self.changes.join(latest, EDGE, "left_anti")
            latest = earlier.unionByName(latest)
        self.changes = save(latest)
        self.changes_size = self.changes.count()
        self._refresh()
        if self.changes_size > self.compact_at * self.base_size:
            self._set_base(self.edges())
            self.compactions += 1
        return inserted, deleted
