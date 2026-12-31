# BD-36: Streaming Dynamic-Graph Analytics on Spark

Incremental PageRank and connected components over batches of added and removed links,
compared against full recomputation.

Team 36, Big Data Analytics (22AIE312): Hithesh R (CH.SC.U4AIE24027) and
Achintya TR (CH.SC.U4AIE24003)

Social networks change all the time, but Spark's graph libraries treat a graph as a
fixed picture and recalculate everything after a change. This project adds a layer on
Apache Spark 3.5 that accepts batches of changes and repairs the old answers instead. It
answers two questions: who is important (PageRank), and who is connected to whom
(connected components).

## Main results

- On Wiki-talk, small batches were up to **2.0x faster** for PageRank and **4.1x faster**
  for connected components.
- Components were exactly right in all 34 measured batches.
- The PageRank error was at most 0.2%, and at least 99 of the top 100 people were the same.
- For large batches, recomputing everything was often as fast or faster. On the smaller
  Higgs graph, incremental PageRank was slower (0.8x to 0.9x), while components still
  gained up to 2.6x.
- Counting the time to apply the batch, incremental throughput was lower than full
  recompute in 4 of the 12 experiments: Wiki-talk with the window at 100,000 and 1,000,000
  events, Wiki-talk inserts only at 1,000,000, and Higgs with the window at 10,000.

![PageRank time per batch](results/latency_pagerank.png)
![Connected components time per batch](results/latency_components.png)

Speed-up on Wiki-talk (full recompute time divided by incremental time):

| Experiment | Batch size | PageRank | Components |
|---|---:|---:|---:|
| 1-year window | 1,000 | 1.8x | 1.8x |
| 1-year window | 10,000 | 1.2x | 1.9x |
| 1-year window | 100,000 | 0.9x | 0.5x |
| 1-year window | 1,000,000 | 1.1x | 0.5x |
| Inserts only | 1,000 | 2.0x | 4.0x |
| Inserts only | 10,000 | 1.5x | 4.1x |
| Inserts only | 100,000 | 1.3x | 2.0x |
| Inserts only | 1,000,000 | 1.0x | 0.4x |

All numbers: [speed](results/speed_table.md), [accuracy](results/accuracy_table.md),
[deletes](results/deletes_table.md). There are also charts for
[throughput](results/throughput.png) and [PageRank error](results/pagerank_error.png).

### Compared with GraphFrames

Average seconds over 3 batches of 1,000 events, from a separate run
([baseline.csv](results/baseline.csv)). GraphFrames used the same damping factor and
stopping limit.

| Graph | PageRank: incremental / full / GraphFrames | Components: incremental / full / GraphFrames |
|---|---:|---:|
| Wiki-talk, 1-year window | 7.5 / 16.3 / 16.3 | 2.9 / 4.8 / 11.5 |
| Wiki-talk, inserts only | 9.2 / 21.1 / 20.7 | 1.7 / 6.3 / 14.7 |
| Higgs, 2-day window | 4.1 / 3.4 / 20.1 | 2.1 / 3.5 / 10.6 |
| Higgs, inserts only | 3.2 / 2.8 / 18.3 | 1.1 / 3.2 / 9.3 |

Components matched GraphFrames exactly. PageRank differed from it by at most 0.33%, with
the same top 100 people. This run was faster overall than the main one, so compare times
only within this table.

### Where the PageRank time goes

For 1,000-event batches on Wiki-talk, about two thirds of an incremental update is spent in
Spark jobs. Copying every person's state to Python takes about 2%, looking up links about
15%, and the Python rounds about 17%.

## How it works

```
dataset -> batches -> delta layer -> incremental PageRank and components -\
                          |                                                -> compare
                          +-------> full recompute ------------------------/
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
4. **Connected components.** Each group keeps a tree of links. A new link can merge two
   groups. A deleted link can only split a group if it is part of the tree, so other
   deletes need no search. If a batch affects more than 200,000 people or links, the
   program recomputes from zero.
5. **Small steps in plain Python.** Starting a Spark job costs more than a small step of
   work, so steps with at most 200,000 links finish on the driver.

## Files and responsibilities

Responsibilities follow the team's agreed work split.

| File | What it does | Responsible |
|---|---|---|
| `src/common.py` | Starts Spark and loads the datasets | Hithesh |
| `src/batches.py` | Starting graph, batches and sliding window | Hithesh |
| `src/delta.py` | Delta layer for inserts and deletes | Hithesh |
| `src/pagerank.py` | Full and incremental PageRank | Hithesh |
| `src/run_experiments.py` | Times both versions and compares the answers | Hithesh |
| `src/run_baseline.py` | GraphFrames comparison and PageRank time split | Hithesh |
| `src/stream_demo.py` | The same update code driven by Spark Structured Streaming | Hithesh |
| `src/charts_speed.py` | Speed charts and table | Hithesh |
| `src/components.py` | Full and incremental connected components | Achintya |
| `src/charts_accuracy.py` | Accuracy chart, accuracy and delete tables | Achintya |
| `tests/test_batches.py`, `test_delta.py`, `test_pagerank.py` | Tests for batches, delta layer and PageRank | Hithesh |
| `tests/toy_graph.py`, `test_components.py` | Small graph with known answers, component tests | Achintya |
| `results/wiki_*.csv` | Wiki-talk measurements | Hithesh |
| `results/higgs_*.csv` | Higgs measurements | Achintya |
| `results/baseline.csv` | GraphFrames comparison and time split | Hithesh |

## Setup

Use Ubuntu 22.04 (native or WSL) with Java 11 or 17 and Python 3.10.

```bash
python3 -m venv ~/bd36-venv
source ~/bd36-venv/bin/activate
pip install -r requirements.txt
```

The first run needs internet access because Spark downloads GraphFrames.

For native Windows with PowerShell, see [SETUP.md](SETUP.md). Ubuntu is what the results
were measured on.

The datasets are too large to include. Download them into a `Data/` folder in the project
root and leave them compressed:

- [wiki-talk-temporal.txt.gz](https://snap.stanford.edu/data/wiki-talk-temporal.txt.gz), 7,833,140 events
- [higgs-activity_time.txt.gz](https://snap.stanford.edu/data/higgs-activity_time.txt.gz), 563,069 events

Both are from the Stanford Network Analysis Project (SNAP).

Then check the setup. It should report 563069 Higgs rows and 2 components:

```bash
python check_setup.py
```

## Running it

Tests use small graphs and do not need the datasets:

```bash
python tests/toy_graph.py
python tests/test_batches.py
python tests/test_delta.py
python tests/test_pagerank.py
python tests/test_components.py
```

Experiments need the datasets and take about an hour. They overwrite the CSV files in
`results/`:

```bash
python src/run_experiments.py
```

The GraphFrames comparison takes about 25 minutes and writes `results/baseline.csv`:

```bash
python src/run_baseline.py
```

The streaming demo takes about a minute. It writes five batches of 1,000 Higgs events as
files, and Spark Structured Streaming picks them up one at a time:

```bash
python src/stream_demo.py
```

The charts and tables are drawn from those CSV files:

```bash
python src/charts_speed.py
python src/charts_accuracy.py
```

## Limits

- All runs used one laptop (Intel i7-1360P, 16 GB) with Spark in local mode.
- There are only 2 or 3 batches per size, so small differences may be chance.
- These graphs fit in one computer's memory. Spark is meant for graphs that do not.
- PageRank loads two numbers per person on the driver, which would have to change for
  very large graphs.
- Timings leave out building the starting graph and its first results.
