"""A 9-person graph small enough to check by hand.

The other tests import it. Run this file to check the expected answers with
plain Python, without Spark:
    python tests/toy_graph.py
"""

START = [(1, 2), (2, 3), (3, 1), (3, 4), (5, 6), (6, 7), (8, 9)]
START_GROUPS = [{1, 2, 3, 4}, {5, 6, 7}, {8, 9}]

# (description, inserted edges, deleted edges, expected groups afterwards)
STEPS = [
    ("insert 4-5 joins two groups", [(4, 5)], [], [{1, 2, 3, 4, 5, 6, 7}, {8, 9}]),
    ("delete 3-4 splits a group", [], [(3, 4)], [{1, 2, 3}, {4, 5, 6, 7}, {8, 9}]),
    ("delete 1-2 changes nothing, 1-3-2 remains", [], [(1, 2)], [{1, 2, 3}, {4, 5, 6, 7}, {8, 9}]),
    ("delete 8-9 leaves two people alone", [], [(8, 9)], [{1, 2, 3}, {4, 5, 6, 7}, {8}, {9}]),
    ("insert and delete together", [(9, 1), (8, 10)], [(5, 6)], [{1, 2, 3, 9}, {4, 5}, {6, 7}, {8, 10}]),
]


def labels(groups):
    """Turn groups into {person: smallest ID in their group}."""
    return {person: min(group) for group in groups for person in group}


def components(edges, vertices):
    """Connected components in plain Python: {person: smallest ID in their group}."""
    leader = {v: v for v in vertices}

    def find(v):
        while leader[v] != v:
            leader[v] = leader[leader[v]]
            v = leader[v]
        return v

    for a, b in edges:
        a, b = find(a), find(b)
        leader[max(a, b)] = min(a, b)
    return {v: find(v) for v in vertices}


def pagerank(edges, vertices, rounds=300):
    """PageRank in plain Python: {person: score}, scores add up to 1."""
    edges = set(edges)
    out = {v: 0 for v in vertices}
    for a, _ in edges:
        out[a] += 1
    rank = {v: 0.15 for v in vertices}
    for _ in range(rounds):
        new = {v: 0.15 for v in vertices}
        for a, b in edges:
            new[b] += 0.85 * rank[a] / out[a]
        rank = new
    total = sum(rank.values())
    return {v: r / total for v, r in rank.items()}


def main():
    edges, vertices = set(START), {v for e in START for v in e}
    assert components(edges, vertices) == labels(START_GROUPS)
    print("ok: starting groups")
    for text, inserted, deleted, groups in STEPS:
        edges = (edges | set(inserted)) - set(deleted)
        vertices |= {v for e in inserted for v in e}
        assert components(edges, vertices) == labels(groups), text
        print("ok:", text)
    # Everyone in a ring is equally important.
    ring = pagerank([(1, 2), (2, 3), (3, 1)], {1, 2, 3})
    assert all(abs(r - 1 / 3) < 1e-9 for r in ring.values())
    print("ok: PageRank on a ring")


if __name__ == "__main__":
    main()
