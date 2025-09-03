#!/usr/bin/env python3
"""
plot_synth_results.py — grid of exec-time vs selectivity

CSV schema (columns used):
    threshold, query_id, compressed|compression|compression_algo,
    num_drives, avg_texecute_ms

Usage:
    python plot_synth_results.py --csv /scratch/benello/results/synth_results.csv \
        --output /scratch/benello/scripts/join_time_grid.pdf
"""
import argparse
import pathlib
from typing import List, Dict

import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.axes import Axes
from matplotlib.figure import Figure


# ---------- helpers ----------

def normalise_safe(s: pd.Series) -> pd.Series:
    s = pd.to_numeric(s, errors="coerce")
    mn, mx = s.min(), s.max()
    if pd.isna(mn) or pd.isna(mx) or mx == mn:
        return pd.Series([0.0] * len(s), index=s.index)
    return (s - mn) / (mx - mn)


def coerce_comp_label(df: pd.DataFrame) -> pd.Series:
    # Prefer explicit algorithm name if present
    if "compression_algo" in df.columns:
        return df["compression_algo"].astype(str)

    # Common alternate names
    for col in ("compression", "compressed"):
        if col in df.columns:
            x = df[col]
            if x.dtype == bool:
                return x.map({True: "Compressed", False: "Uncompressed"})
            m = (
                x.astype(str).str.strip().str.lower()
                 .map({
                     "1": "compressed", "true": "compressed", "yes": "compressed",
                     "0": "uncompressed", "false": "uncompressed", "no": "uncompressed",
                     "compressed": "compressed", "uncompressed": "uncompressed"
                 })
            )
            return m.str.capitalize()
    return pd.Series(["Unknown"] * len(df), index=df.index)


# ---------- plotting ----------

def build_figure(df: pd.DataFrame, legend_outside: bool = True) -> Figure:
    queries: List[int] = sorted(df["query_id"].unique())
    drives:  List[int] = sorted(df["num_drives"].unique())

    nrows, ncols = len(drives), len(queries)
    fig, axes = plt.subplots(
        nrows=nrows, ncols=ncols,
        figsize=(3.0 * ncols, 2.4 * nrows),
        sharex="col",           # share x per column
        # DO NOT share y; we set consistent per-row limits manually
        constrained_layout=False,
    )
    if nrows == 1: axes = axes.reshape(1, -1)
    if ncols == 1: axes = axes.reshape(-1, 1)

    markers    = ["o", "s", "^", "D", "v", "X", "P", "*", "+", "<", ">"]
    linestyles = ["-", "--", ":", "-."]

    # Compute a y-maximum per row (num_drives) with a bit of headroom
    row_ymax: Dict[int, float] = {}
    for drv in drives:
        m = pd.to_numeric(df.loc[df["num_drives"] == drv, "time_s"], errors="coerce").max()
        row_ymax[drv] = 1.05 * (m if pd.notna(m) else 1.0)

    # Collect legend handles from what we actually plot
    legend_handles = {}

    for r, drv in enumerate(drives):
        for c, q in enumerate(queries):
            ax: Axes = axes[r, c]
            panel = df[(df["num_drives"] == drv) & (df["query_id"] == q)]
            if panel.empty:
                ax.set_title(f"Q{q}J", fontsize="medium")
                ax.axis("off")
                continue

            for i, (comp, chunk) in enumerate(panel.groupby("comp_label", dropna=True)):
                chunk = chunk.sort_values("selectivity")
                h, = ax.plot(
                    chunk["selectivity"].to_numpy(),
                    chunk["time_s"].to_numpy(),
                    marker=markers[i % len(markers)],
                    linestyle=linestyles[i % len(linestyles)],
                    linewidth=1.3,
                    label=str(comp),
                )
                legend_handles.setdefault(str(comp), h)

            if r == nrows - 1:
                ax.set_xlabel("Selectivity")
            if c == 0:
                ax.set_ylabel(f"{drv} Drive{'s' if drv > 1 else ''}\nExecution Time (s)")

            ax.set_title(f"Q{q}J", fontsize="medium")
            ax.grid(True, linestyle=":", alpha=0.4)
            ax.set_xlim(0, 1)                 # consistent x-range
            ax.set_ylim(0, row_ymax[drv])     # per-row y-range to prevent clipping

    # Legend from plotted series only
    labels, handles = zip(*sorted(legend_handles.items()))
    if legend_outside:
        fig.legend(handles, labels, loc="upper center", ncol=len(labels), frameon=False)
        fig.subplots_adjust(top=0.92)
    else:
        axes[0, 0].legend(handles, labels, frameon=False)

    return fig


# ---------- CLI ----------

def main() -> None:
    p = argparse.ArgumentParser(description="Visualise join execution-time results.")
    p.add_argument("--csv", required=True, type=pathlib.Path,
                   help="Path to CSV with results.")
    p.add_argument("--output", default="join_time_grid.pdf", type=pathlib.Path,
                   help="Output figure path (extension controls format).")
    p.add_argument("--legend-inside", action="store_true",
                   help="Place legend inside grid instead of above.")
    args = p.parse_args()

    if not args.csv.is_file():
        raise SystemExit(f"Input CSV '{args.csv}' does not exist.")

    df = pd.read_csv(args.csv)

    # Derived columns
    df["selectivity"] = normalise_safe(df["threshold"])
    df["time_s"]      = pd.to_numeric(df["avg_texecute_ms"], errors="coerce") / 1000.0
    df["comp_label"]  = coerce_comp_label(df)

    fig = build_figure(df, legend_outside=not args.legend_inside)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output, bbox_inches="tight")
    print(f"Saved figure -> {args.output.resolve()}")


if __name__ == "__main__":
    main()
