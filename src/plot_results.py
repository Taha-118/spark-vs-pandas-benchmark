"""Turn results/results.csv into three PNG charts."""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
COLORS = {"pandas": "#257de0", "spark": "#f47230"}
LABELS = {"pandas": "Pandas", "spark": "Spark (all threads)"}
TITLES = {"filter": "Filter + sum", "groupby": "Group by", "join": "Join", "top3": "Top 3 per customer"}
INK, MUTED = "#191919", "#666666"

plt.rcParams.update({
    "font.size": 10, "text.color": INK, "axes.labelcolor": MUTED,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.edgecolor": "#cccccc",
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": "#ececec", "axes.axisbelow": True,
})


def short(n):
    return f"{n / 1e6:g}M" if n >= 1e6 else f"{n / 1e3:g}K"


def size_chart(df, column, ylabel, title, path, log):
    cores = df.loc[df["engine"] == "spark", "threads"].max()
    df = df[(df["engine"] == "pandas") | (df["threads"] == cores)]
    sizes = sorted(df["rows"].unique())
    fig, axes = plt.subplots(2, 2, figsize=(10, 7), sharex=True, sharey=True)
    for ax, name in zip(axes.flat, TITLES):
        for engine in COLORS:
            part = df[(df["engine"] == engine) & (df["workload"] == name)].sort_values("rows")
            ax.plot([sizes.index(r) for r in part["rows"]], part[column], marker="o",
                    markersize=8, linewidth=2, color=COLORS[engine], label=LABELS[engine])
        ax.set_title(TITLES[name], loc="left", fontsize=11, color=INK)
        ax.set_xticks(range(len(sizes)), [short(s) for s in sizes])
        if log:
            ax.set_yscale("log")
            ax.yaxis.set_major_formatter(lambda v, _: f"{v:g}")
    if not log:  # set once all four panels are drawn, so no line is cut off
        axes.flat[0].set_ylim(0, df[column].max() * 1.08)
    fig.supxlabel("Number of rows", color=MUTED)
    fig.supylabel(ylabel, color=MUTED)
    fig.suptitle(title, x=0.02, ha="left", fontsize=14)
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", ncols=2, frameon=False)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def scaling_chart(df, path):
    rows = df["rows"].max()
    df = df[(df["engine"] == "spark") & (df["rows"] == rows)]
    threads = sorted(df["threads"].unique())
    fig, axes = plt.subplots(2, 2, figsize=(10, 7), sharex=True, sharey=True)
    for ax, name in zip(axes.flat, TITLES):
        times = df[df["workload"] == name].set_index("threads")["median_s"].sort_index()
        speedup = times.loc[threads[0]] / times
        ax.plot(threads, [t / threads[0] for t in threads], "--", color="#9c9c9c",
                linewidth=1.5, label="Ideal")
        ax.plot(speedup.index, speedup, marker="o", markersize=8, linewidth=2,
                color=COLORS["spark"], label="Measured")
        last = speedup.index[-1]
        ax.annotate(f"{speedup.loc[last]:.1f}x", (last, speedup.loc[last]),
                    xytext=(0, 9), textcoords="offset points", ha="center", color=INK)
        ax.set_title(TITLES[name], loc="left", fontsize=11, color=INK)
        ax.set_xticks(threads)
        ax.set_ylim(bottom=0)
    fig.supxlabel("Spark threads", color=MUTED)
    fig.supylabel(f"Speedup compared with {threads[0]} thread(s)", color=MUTED)
    fig.suptitle(f"Spark speedup at {short(rows)} rows", x=0.02, ha="left", fontsize=14)
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", ncols=2, frameon=False)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", type=Path, default=ROOT / "results")
    folder = parser.parse_args().dir
    df = pd.read_csv(folder / "results.csv")
    size_chart(df, "median_s", "Median time in seconds (log scale)", "Run time by data size",
               folder / "time_by_size.png", log=True)
    size_chart(df, "peak_mb", "Peak memory in MB", "Peak memory by data size",
               folder / "memory_by_size.png", log=False)
    scaling_chart(df, folder / "spark_scaling.png")
    print(f"Charts saved in {folder}")


if __name__ == "__main__":
    main()
