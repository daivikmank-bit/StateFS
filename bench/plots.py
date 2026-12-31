"""Draws bench/out/*.png from the CSV files the other scripts wrote."""
import csv
import statistics
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

OUT = Path(__file__).resolve().parent / "out"
INK, INK2, GRID = "#191919", "#666666", "#e2e2e2"
# Colour, marker and line style all follow the system, so no pair depends on colour alone.
SYSTEMS = {"statefs": ("StateFS", "#257de0", "o", "-"), "log-replay": ("Log replay (B3)", "#f47230", "s", "-"),
           "checkpoint": ("Full checkpoint rollback (B4)", "#00b894", "^", "-"),
           "restart": ("Full restart (B1)", "#f2a600", "D", "-"),
           "no-observed-hash": ("Without observed hashes (B5)", "#ee7fac", "v", "--")}
plt.rcParams.update({"font.size": 10, "text.color": INK, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
                     "axes.edgecolor": GRID, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "axes.grid.axis": "y", "grid.color": GRID, "grid.linewidth": 1, "axes.axisbelow": True, "xtick.major.pad": 9})


def rows(name):
    path = OUT / name
    if not path.exists():
        print(f"skipped: {path} does not exist", file=sys.stderr)
        return []
    with open(path) as f:
        return list(csv.DictReader(f))


def line(ax, xs, ys, system):
    label, color, marker, style = SYSTEMS[system]
    ax.plot(xs, ys, style, color=color, marker=marker, ms=8, lw=2, mec="white", mew=1.5, label=label, clip_on=False,
            zorder=5 if system == "statefs" else 3)


def mean_kept(data, x, **where):
    groups = {}
    for r in data:
        if all(r[k] == v for k, v in where.items()):
            groups.setdefault(int(r[x]), []).append(float(r["kept"]) * 100)
    xs = sorted(groups)
    return xs, [statistics.mean(groups[k]) for k in xs]


def save(fig, name):
    fig.savefig(OUT / name, dpi=160, bbox_inches="tight")
    plt.close(fig)
    print(OUT / name)


def work_kept(data):
    faults = [("tamper", "Tampering, found 4 steps later"), ("crash", "Node crash (StateFS = log replay)"), ("revoke", "Result declared bad")]
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.6), sharey=True)
    for ax, (fault, title) in zip(axes, faults):
        for s in reversed(SYSTEMS):
            xs, ys = mean_kept(data, "branches", scenario="branching", fault=fault, system=s)
            if xs:
                line(ax, range(len(xs)), ys, s)
                ax.set_xticks(range(len(xs)), xs)
        ax.set(title=title, xlabel="Parallel branches", ylim=(0, 100))
        ax.title.set_size(10)
        ax.tick_params(length=0)
    axes[0].set_ylabel("Mean work kept (%)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles[::-1], labels[::-1], loc="upper center", ncol=5, frameon=False, bbox_to_anchor=(.5, 1.08), fontsize=9)
    save(fig, "work_kept.png")


def observed(data):
    fig, ax = plt.subplots(figsize=(5, 3.4))
    for s in ("no-observed-hash", "statefs"):
        xs, ys = mean_kept(data, "delay", scenario="detection_delay", system=s)
        line(ax, xs, ys, s)
    ax.set(xlabel="Steps between tampering and detection", ylabel="Mean work kept (%)", ylim=(0, 100), xticks=xs)
    ax.tick_params(length=0)
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(.5, 1), ncol=2, fontsize=9)
    save(fig, "observed_hash.png")


def crossover(models):
    fig, axes = plt.subplots(1, len(models), figsize=(4.6 * len(models), 3.4), sharey=True, squeeze=False)
    for ax, data in zip(axes[0], models):
        x = [int(r["tokens"]) for r in data]
        for key, label, color, marker in (("f_full", "Save the whole cache", "#257de0", "o"),
                                          ("f_incremental", "Save only new tokens", "#f47230", "s")):
            ax.plot(x, [float(r[key]) if r[key] != "never" else float("nan") for r in data], "-", color=color,
                    marker=marker, ms=8, lw=2, mec="white", mew=1.5, label=label)
        ax.set_xscale("log", base=2)
        ax.set_xticks(x, [f"{v:,}" for v in x])
        ax.set(xlabel="Tokens in the cache", ylim=(0, None))
        ax.set_title(f"{data[0]['model'].split('/')[-1]} on {data[0]['device']}", fontsize=10)
        ax.tick_params(length=0, which="both")
    axes[0][0].set_ylabel("Break-even failures per interval")
    axes[0][0].legend(frameon=False)
    save(fig, "kv_crossover.png")


if __name__ == "__main__":
    kept = rows("recovery.csv")
    if kept:
        work_kept(kept)
        observed(kept)
    kv = [r for r in (rows("kv_crossover_qwen0.5b_mps.csv"), rows("kv_crossover_qwen1.5b_mps.csv")) if r]
    if kv:
        crossover(kv)
