"""Connected components: who can reach whom, ignoring arrow direction.

A component is named after the smallest ID in it.
"""
from pyspark.sql import functions as F

from common import fetch_rows, pick, to_table
from delta import save

# Up to this many links, plain Python on the driver is faster than Spark jobs.
SMALL = 200_000


def both_ways(edges):
    """Every edge in both directions, without repeats or self-loops: src, dst."""
    pairs = edges.select("src", "dst").where("src != dst")
    return pairs.union(pairs.select("dst", "src")).distinct()


def _connect_small(links):
    """Union-find in plain Python. Returns rows of (id, component)."""
    leader = {}

    def find(v):
        leader.setdefault(v, v)
        while leader[v] != v:
            leader[v] = leader[leader[v]]
            v = leader[v]
        return v

    for a, b in links:
        a, b = find(a), find(b)
        if a != b:
            leader[max(a, b)] = min(a, b)
    return [(v, find(v)) for v in list(leader)]


def connect(links, small=SMALL):
    """Components of the graph made by links (src, dst).

    Returns id, component for everyone who appears in links.

    Each round, everyone points at their smallest neighbour if it is smaller
    than they are. Following the pointers to the end gives groups. Each group is
    then squeezed into one node, and links inside a group vanish. The graph
    shrinks quickly, and once it is small, plain Python finishes the job.
    """
    spark = links.sparkSession
    links = save(links.select("src", "dst").where("src != dst"))
    result = None
    while True:
        few = links.limit(small + 1).count() <= small
        if few:
            rows = _connect_small((r["src"], r["dst"]) for r in links.collect())
            pointer = to_table(spark, id=[v for v, _ in rows], component=[c for _, c in rows])
        else:
            pointer = save(
                links.union(links.select("dst", "src"))
                .groupBy(F.col("src").alias("id"))
                .agg(F.min("dst").alias("smallest"))
                .select("id", F.least("id", "smallest").alias("component"))
            )
            # Follow pointers until everyone points at the end of their chain.
            while True:
                ahead = pointer.select(F.col("id").alias("component"), F.col("component").alias("next"))
                pointer = save(pointer.join(ahead, "component")
                               .select("id", F.col("next").alias("component"),
                                       (F.col("next") != F.col("component")).alias("moved")))
                moved = pointer.where("moved").limit(1).count()
                pointer = pointer.select("id", "component")
                if not moved:
                    break
        if result is None:
            result = pointer
        else:
            step = pointer.select(F.col("id").alias("component"), F.col("component").alias("next"))
            result = result.join(step, "component", "left").select(
                "id", F.coalesce("next", "component").alias("component"))
        result = save(result)
        if few:
            return result
        for end in ("src", "dst"):
            step = pointer.select(F.col("id").alias(end), "component")
            links = links.join(step, end).drop(end).withColumnRenamed("component", end)
        links = save(links.select("src", "dst").where("src != dst").distinct())


def full_components(edges, vertices, small=SMALL):
    """Compute components from zero: id, component."""
    found = connect(edges, small)
    return save(vertices.join(found, "id", "left")
                .select("id", F.coalesce("component", "id").alias("component")))


# --- Incremental version -----------------------------------------------------
#
# State: id, component, parent. The parents form a tree inside each component:
# following them leads to the component's root, whose parent is empty.
#
# The tree makes deletes cheap. If a deleted edge is not a tree edge, the tree
# still connects everyone and nothing can have split. If it is a tree edge, only
# the people below it are cut off, so only they need a new connection.


def _grow_tree(links, start):
    """Spread outwards from start along links, one step per round.

    links: src, dst (both ways). start: id, component.
    Returns id, component, parent for everyone reached, without start.
    """
    front, found = start, None
    done = save(start.select("id"))
    while True:
        new = save(
            links.join(F.broadcast(front.select(F.col("id").alias("src"), "component")), "src")
            .groupBy(F.col("dst").alias("id"))
            .agg(F.min(F.struct("src", "component")).alias("via"))
            .join(done, "id", "left_anti")
            .select("id", F.col("via.component").alias("component"), F.col("via.src").alias("parent"))
        )
        if new.limit(1).count() == 0:
            return found
        found = new if found is None else save(found.union(new))
        done = save(done.union(new.select("id")))
        front = new


def start_components(edges, vertices, small=SMALL):
    """Full components plus the trees that later updates need: id, component, parent."""
    labels = full_components(edges, vertices, small)
    roots = labels.where("id = component")
    links = save(both_ways(edges))
    found = _grow_tree(links, roots)
    state = roots.withColumn("parent", F.lit(None).cast("long"))
    return save(state if found is None else state.unionByName(found))


def _find(table, column, values):
    """Rows of table whose column is one of values, as a list."""
    if not values:
        return []
    return pick(table, column, values).collect()


def _repair(neighbours, component_of, people):
    """Reconnect cut-off people.

    neighbours: {person: their neighbours}, for people only.
    component_of: {neighbour outside people: component}.
    Returns ({person: (component, parent)}, number who found no way back).
    A new component gets the temporary name -ID-1, as its real name may still be
    in use by the component it left.
    """
    placed, front = {}, []
    for v in people:
        for w in neighbours.get(v, ()):
            if w not in people:
                placed[v] = (component_of[w], w)
                front.append(v)
                break

    def spread(front):
        while front:
            following = []
            for v in front:
                for w in neighbours.get(v, ()):
                    if w in people and w not in placed:
                        placed[w] = (placed[v][0], v)
                        following.append(w)
            front = following

    spread(front)
    lost = sorted(people - placed.keys())
    for v in lost:  # smallest first, so v is the smallest ID in its new component
        if v not in placed:
            placed[v] = (-v - 1, None)
            spread([v])
    return placed, len(lost)


def update_components(edges, state, inserted, deleted, small=SMALL):
    """Update the state after a batch. Returns (state, stats).

    edges is the graph after the batch; inserted and deleted are the pairs that
    appeared and disappeared (src, dst).

    Spark searches the big tables. The decisions are made in plain Python, on the
    few people a batch affects. If that is more than `small`, start again instead.
    """
    spark = edges.sparkSession
    stats = {"tree_edges_cut": 0, "affected": 0, "split_off": 0, "fallback": 0}

    def recompute():
        stats["fallback"] = 1
        everyone = (state.select("id").union(inserted.select("src")).union(inserted.select("dst")).distinct())
        return start_components(edges, everyone, small), stats

    changes = (inserted.select("src", "dst", F.lit(1).alias("new"))
               .union(deleted.select("src", "dst", F.lit(0).alias("new")))
               .where("src != dst").limit(small + 1).collect())
    if len(changes) > small:
        return recompute()
    added = [(r["src"], r["dst"]) for r in changes if r["new"]]
    removed = [(r["src"], r["dst"]) for r in changes if not r["new"]]

    # 1. Look up everyone at the end of a changed edge. New people start alone.
    ends = {v for pair in added + removed for v in pair}
    known = {r["id"]: (r["component"], r["parent"]) for r in _find(state, "id", ends)}
    new = ends - known.keys()
    known.update((v, (v, None)) for v in new)

    # 2. Deleted tree edges: the child is cut off, unless the opposite arrow remains.
    cut = {(a, b) for a, b in removed if known[a][1] == b} | {(b, a) for a, b in removed if known[b][1] == a}
    if cut:
        arrows = sorted(cut | {(b, a) for a, b in cut})
        wanted = to_table(spark, src=[a for a, _ in arrows], dst=[b for _, b in arrows])
        for r in edges.join(F.broadcast(wanted), ["src", "dst"], "left_semi").select("src", "dst").collect():
            cut -= {(r["src"], r["dst"]), (r["dst"], r["src"])}
    affected = {child for child, _ in cut}
    stats["tree_edges_cut"] = len(affected)

    # Everyone below a cut is cut off too.
    front = affected
    while front:
        front = {r["id"] for r in _find(state.select("id", "parent"), "parent", front)} - affected
        affected = affected | front
        if len(affected) > small:
            return recompute()

    # 3. Components joined by new edges: keep the biggest, re-attach the others to it.
    joins = {(known[a][0], known[b][0]) for a, b in added if known[a][0] != known[b][0]}
    group = dict(_connect_small(joins))
    size = {c: 1 for c in group if c in new}
    old = group.keys() - new
    if old:
        wanted = to_table(spark, component=old)
        counts = state.join(F.broadcast(wanted), "component").groupBy("component").count()
        size.update((r["component"], r["count"]) for r in counts.collect())
    biggest = {}
    for c, g in group.items():
        biggest[g] = max(biggest.get(g, (0, 0)), (size[c], c))
    moving = {c for c, g in group.items() if biggest[g][1] != c}
    if len(affected) + sum(size[c] for c in moving) > small:
        return recompute()
    affected = affected | (moving & new)
    affected |= {r["id"] for r in _find(state.select("id", "component"), "component", moving - new)}
    stats["affected"] = len(affected)

    # 4. Look only at the edges of affected people, and reconnect them.
    neighbours, component_of = {}, {}
    if affected:
        arrows = edges.select("src", "dst")
        back = arrows.select(F.col("dst").alias("src"), F.col("src").alias("dst"))
        rows = fetch_rows(pick(arrows, "src", affected).select("src", "dst")
                          .union(pick(back, "src", affected).select("src", "dst"))
                          .where("src != dst").limit(small + 1))
        if len(rows) > small:
            return recompute()
        for src, dst in rows:
            neighbours.setdefault(src, []).append(dst)
        outside = {dst for _, dst in rows} - affected
        component_of = {v: known[v][0] for v in outside if v in known}
        component_of.update((r["id"], r["component"]) for r in
                            _find(state.select("id", "component"), "id", outside - known.keys()))
    placed, stats["split_off"] = _repair(neighbours, component_of, affected)
    for v in new - affected:
        placed[v] = (v, None)

    # 5. Name every changed component after its smallest ID.
    lowest = {}
    for v, (c, _) in placed.items():
        lowest[c] = min(lowest.get(c, v), v)
    # If the person a component is named after moved away, search what is left of it.
    unnamed = {v for v in affected if placed[v][0] != v and v not in new}
    if unnamed:
        left = pick(state, "component", unnamed)
        left = left.join(F.broadcast(to_table(spark, id=affected)), "id", "left_anti")
        for r in left.groupBy("component").agg(F.min("id").alias("low")).collect():
            c = r["component"]
            lowest[c] = min(lowest.get(c, r["low"]), r["low"])
    rename = {c: low for c, low in lowest.items() if c < 0 or c in unnamed or low < c}

    # 6. Write the changes into the state.
    ids = list(placed)
    if ids:
        moved = to_table(spark, id=ids, new_component=[rename.get(placed[v][0], placed[v][0]) for v in ids],
                         new_parent=[placed[v][1] for v in ids])
        hit = F.col("new_component").isNotNull()
        state = (state.unionByName(to_table(spark, id=new, component=new, parent=[None] * len(new)))
                 .join(F.broadcast(moved), "id", "left"))
        if rename:
            names = to_table(spark, component=list(rename), name=list(rename.values()))
            state = state.join(F.broadcast(names), "component", "left")
        else:
            state = state.withColumn("name", F.lit(None).cast("long"))
        state = save(state.select(
            "id",
            F.coalesce("new_component", "name", "component").alias("component"),
            F.when(hit, F.col("new_parent")).otherwise(F.col("parent")).alias("parent")))
    return state, stats
