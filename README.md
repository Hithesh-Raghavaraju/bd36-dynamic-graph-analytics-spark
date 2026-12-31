# BD-36: Streaming Dynamic-Graph Analytics on Spark

**Data layer, incremental PageRank and speed experiments**

Hithesh R (CH.SC.U4AIE24027), Team 36, Big Data Analytics (22AIE312)

Social networks change all the time, but Spark's graph libraries treat a graph as a
fixed picture and recalculate everything after a change. This project adds a layer on
Apache Spark 3.5 that accepts batches of added and removed links and repairs the old
answers instead.

The full project covers two algorithms: PageRank and connected components. This
repository holds the part assigned to Hithesh in the team's work split. Connected
components are the part of Achintya TR (CH.SC.U4AIE24003) and are not included here.

## Main results

On the Wiki-talk dataset, compared with a full recompute:

- PageRank updates were up to **2.0x faster** for small batches.
- The total PageRank difference was at most **0.2%**, and at least 99 of the top 100
  people were the same.
- Large batches gained little or nothing. With a 1-year window, the advantage was gone
  by 100,000 events per batch.
- On the smaller Higgs graph, incremental PageRank was slower (0.8x to 0.9x).

![PageRank time per batch](results/latency_pagerank.png)

| Wiki-talk experiment | Batch size | Incremental (s) | Full (s) | Speed-up |
|---|---:|---:|---:|---:|
| 1-year window | 1,000 | 11.9 | 21.1 | 1.8x |
| 1-year window | 10,000 | 15.3 | 18.9 | 1.2x |
| 1-year window | 100,000 | 23.6 | 21.4 | 0.9x |
| 1-year window | 1,000,000 | 29.4 | 33.6 | 1.1x |
| Inserts only | 1,000 | 16.9 | 33.8 | 2.0x |
| Inserts only | 10,000 | 21.2 | 31.1 | 1.5x |
| Inserts only | 100,000 | 22.5 | 28.6 | 1.3x |
| Inserts only | 1,000,000 | 45.6 | 45.2 | 1.0x |

The [full speed table](results/speed_table.md) also has the Higgs and connected
components timings. Those come from the combined team run.

## How it works

```
dataset -> batches -> delta layer -> incremental PageRank -\
                          |                                 -> compare time and answers
                          +-------> full PageRank ---------/
```

1. **Batches.** Events are sorted by time. The first 60% form the starting graph and the
   rest is cut into batches. An optional sliding window expires old events, which creates
   deletes.
2. **Delta layer.** Spark tables cannot be edited, so the graph is a large cached base
   table plus a small table of changes. When the changes pass 20% of the base, they are
   folded into a new one.
3. **PageRank.** Each person has a rank and a residual, which is importance that has
   arrived but has not been passed on. A batch creates residuals only around the links
   that changed, and rounds continue until every residual is below 0.001.
4. **Small steps in plain Python.** Starting a Spark job costs more than a small round of
   work, so rounds with at most 200,000 active links finish on the driver.

## Files

| File | What it does |
|---|---|
| `src/common.py` | Starts Spark and loads the datasets |
| `src/batches.py` | Starting graph, batches and sliding window |
| `src/delta.py` | Delta layer for inserts and deletes |
| `src/pagerank.py` | Full and incremental PageRank |
| `src/run_experiments.py` | Times both versions and compares the answers |
| `src/charts_speed.py` | Draws the speed charts and writes the table |
| `tests/` | Checks for batches, delta layer and PageRank |
| `results/` | Wiki-talk measurements, charts and speed table |

## Setup

Use Ubuntu 22.04 (native or WSL) with Java 11 or 17 and Python 3.10.

```bash
python3 -m venv ~/bd36-venv
source ~/bd36-venv/bin/activate
pip install "pyspark>=3.5,<3.6" "graphframes-py==0.9.3" "pandas>=2.2,<3" \
            "numpy>=1.26,<2" "pyarrow>=14,<20" "matplotlib>=3.9" setuptools
```

The first run needs internet access because Spark downloads GraphFrames.

The datasets are too large to include. Download them into a `Data/` folder in the project
root and leave them compressed:

- [wiki-talk-temporal.txt.gz](https://snap.stanford.edu/data/wiki-talk-temporal.txt.gz), 7,833,140 events
- [higgs-activity_time.txt.gz](https://snap.stanford.edu/data/higgs-activity_time.txt.gz), 563,069 events

Both are from the Stanford Network Analysis Project (SNAP).

## Running it

These work with this repository alone. The last two need the datasets.

```bash
python tests/test_batches.py
python tests/test_delta.py
python src/common.py
python src/batches.py
```

Two scripts also need files from Achintya's part:

| Command | Also needs |
|---|---|
| `python tests/test_pagerank.py` | `tests/toy_graph.py` |
| `python src/run_experiments.py` (about an hour) | `src/components.py` |

`python src/charts_speed.py` rebuilds the charts from the CSV files in `results/`. The
Higgs CSV files are in Achintya's part, so running it here overwrites the saved charts
and table with versions that have no Higgs data.

## Limits

- All runs used one laptop (Intel i7-1360P, 16 GB) with Spark in local mode.
- There are only 2 or 3 batches per size, so small differences may be chance.
- These graphs fit in one computer's memory. Spark is meant for graphs that do not.
- PageRank loads two numbers per person on the driver, which would have to change for
  very large graphs.
- Timings leave out building the starting graph and its first results.
