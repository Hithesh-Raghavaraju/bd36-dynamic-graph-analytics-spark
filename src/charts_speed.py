"""Draw the speed charts and write a results table.

Run after run_experiments.py: python src/charts_speed.py
"""
import csv
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parent.parent / "results"
PANELS = [
    ("wiki_window_365d", "Wiki-talk, 1-year window"),
    ("wiki_insert_only", "Wiki-talk, inserts only"),
    ("higgs_window_2d", "Higgs, 2-day window"),
    ("higgs_insert_only", "Higgs, inserts only"),
]
INCREMENTAL, FULL = "#257de0", "#f47230"
INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"


def load(name):
    """Results of one experiment as {batch size: [row, ...]}, numbers converted."""
    path = RESULTS / f"{name}.csv"
    if not path.exists():
        return {}
    by_size = defaultdict(list)
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            row = {k: v if k in ("dataset", "window_days") else float(v) for k, v in row.items()}
            by_size[int(row["batch_size"])].append(row)
    return dict(sorted(by_size.items()))


def mean(rows, value):
    return sum(value(r) for r in rows) / len(rows)


def short(n):
    return f"{n // 1_000_000}M" if n >= 1_000_000 else f"{n // 1_000}K"


def draw_panels(title, note, series, file_name, y_label, log=False, y_max=None):
    """One small chart per experiment. series = [(name, color, row -> value)].

    Dots are single batches; the line joins the averages.
    """
    panels = [(load(name), text) for name, text in PANELS]
    fig, axes = plt.subplots(1, len(panels), figsize=(14, 4.3), facecolor="white")
    for ax, (data, text) in zip(axes, panels):
        sizes = list(data)
        spots = range(len(sizes))
        for name, color, value in series:
            for x, size in zip(spots, sizes):
                ax.scatter([x] * len(data[size]), [value(r) for r in data[size]], s=14, color=color, alpha=0.45,
                           linewidths=0, zorder=2)
            ax.plot(spots, [mean(data[s], value) for s in sizes], color=color, linewidth=2, marker="o",
                    markersize=8, markeredgecolor="white", markeredgewidth=1.5, label=name, zorder=3,
                    solid_capstyle="round")
        if log:
            ax.set_yscale("log")
            ax.yaxis.set_major_formatter("{x:,.0f}")
            ax.minorticks_off()
        else:
            ax.set_ylim(0, y_max)
            ax.margins(y=0.1)
        ax.set_xlim(-0.35, len(sizes) - 0.65)
        ax.set_xticks(list(spots), [short(s) for s in sizes])
        ax.set_title(text, fontsize=10.5, color=INK, loc="left")
        ax.set_xlabel("New events per batch", fontsize=9, color=MUTED)
        ax.grid(axis="y", color=GRID, linewidth=1)
        ax.set_axisbelow(True)
        ax.tick_params(colors=MUTED, labelsize=9, length=0)
        for side, line in ax.spines.items():
            line.set_visible(side == "bottom")
            line.set_color(GRID)
    axes[0].set_ylabel(y_label, fontsize=9, color=MUTED)
    fig.suptitle(title, x=0.01, y=0.985, ha="left", fontsize=14, color=INK)
    fig.text(0.01, 0.885, note, fontsize=9.5, color=MUTED)
    if len(series) > 1:
        handles, labels = axes[0].get_legend_handles_labels()
        fig.legend(handles, labels, loc="upper right", ncols=len(series), frameon=False, fontsize=10,
                   labelcolor=INK, bbox_to_anchor=(0.995, 0.995))
    fig.tight_layout(rect=(0, 0, 1, 0.88))
    fig.savefig(RESULTS / file_name, dpi=160)
    plt.close(fig)
    print("saved", file_name)


def write_table():
    lines = [
        "| Experiment | Batch size | Apply batch (s) | PageRank incr. / full (s) | Speed-up "
        "| Components incr. / full (s) | Speed-up | Restarted from zero |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for name, text in PANELS:
        for size, rows in load(name).items():
            avg = lambda key: mean(rows, lambda r: r[key])
            restarts = int(sum(r["cc_fallback"] for r in rows))
            lines.append(
                f"| {text} | {size:,} | {avg('apply_s'):.1f} "
                f"| {avg('pr_inc_s'):.1f} / {avg('pr_full_s'):.1f} | {avg('pr_full_s') / avg('pr_inc_s'):.1f}x "
                f"| {avg('cc_inc_s'):.1f} / {avg('cc_full_s'):.1f} | {avg('cc_full_s') / avg('cc_inc_s'):.1f}x "
                f"| {restarts} of {len(rows)} |")
    (RESULTS / "speed_table.md").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(lines))


def main():
    dots = "Small dots are single batches, lines join the averages. Each panel has its own scale."
    for key, name in (("pr", "PageRank"), ("cc", "connected components")):
        draw_panels(f"Time to update {name} after a batch", dots,
                    [("Incremental", INCREMENTAL, lambda r, k=key: r[f"{k}_inc_s"]),
                     ("Full recompute", FULL, lambda r, k=key: r[f"{k}_full_s"])],
                    f"latency_{'pagerank' if key == 'pr' else 'components'}.png", "Seconds")
    draw_panels("Events processed per second",
                "New events divided by the time to apply the batch and update both PageRank and components. Log scale.",
                [("Incremental", INCREMENTAL,
                  lambda r: r["added"] / (r["apply_s"] + r["pr_inc_s"] + r["cc_inc_s"])),
                 ("Full recompute", FULL,
                  lambda r: r["added"] / (r["apply_s"] + r["pr_full_s"] + r["cc_full_s"]))],
                "throughput.png", "Events per second", log=True)
    write_table()


if __name__ == "__main__":
    main()
