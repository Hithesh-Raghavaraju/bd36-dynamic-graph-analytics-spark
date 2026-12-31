"""Draw the accuracy chart and write the accuracy and delete tables.

Run after run_experiments.py: python src/charts_accuracy.py
"""
from charts_speed import INCREMENTAL, PANELS, RESULTS, draw_panels, load, mean


def write_table(file_name, lines):
    (RESULTS / file_name).write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(lines) + "\n")


def main():
    draw_panels("PageRank error of the incremental version",
                "Sum of all score differences from a full recompute, as a percentage. All scores together add up to 100%.",
                [("Incremental", INCREMENTAL, lambda r: 100 * r["pr_l1_error"])],
                "pagerank_error.png", "Error (%)")

    accuracy = ["| Experiment | Batch size | Batches | PageRank error | Top 100 in common (lowest) | People in a wrong component |",
                "|---|---|---|---|---|---|"]
    deletes = ["| Experiment | Batch size | Pairs added | Pairs deleted | Tree edges cut | People re-attached or split off | Split off |",
               "|---|---|---|---|---|---|---|"]
    for name, text in PANELS:
        for size, rows in load(name).items():
            avg = lambda key: mean(rows, lambda r: r[key])
            accuracy.append(f"| {text} | {size:,} | {len(rows)} | {100 * avg('pr_l1_error'):.3f}% "
                            f"| {int(min(r['pr_top100'] for r in rows))} "
                            f"| {int(sum(r['cc_mismatches'] for r in rows))} |")
            # After a restart from zero there is nothing to count.
            counted = [r for r in rows if not r["cc_fallback"]]
            if "window" in name:
                parts = [f"{mean(counted, lambda r: r[k]):,.0f}" if counted else "restarted"
                         for k in ("tree_edges_cut", "cc_affected", "cc_split_off")]
                deletes.append(f"| {text} | {size:,} | {avg('inserted_pairs'):,.0f} | {avg('deleted_pairs'):,.0f} | "
                               + " | ".join(parts) + " |")
    write_table("accuracy_table.md", accuracy)
    write_table("deletes_table.md", deletes)


if __name__ == "__main__":
    main()
