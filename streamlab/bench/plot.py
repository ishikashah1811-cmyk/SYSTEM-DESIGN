"""Turns the benchmark runs (bench/results/*.csv) into graphs and a summary.

  python bench/plot.py                 reads and writes bench/results
  python bench/plot.py --results DIR

Writes, next to the CSVs:
  stalls.png     share of time the video was stalled, fixed vs adaptive
  latency.png    input-to-photon p95, fixed vs adaptive
  bitrate.png    received bitrate over time, one panel per scenario
  tiers.png      the adaptive runs' tier over time, with the stalls
  summary.csv    one row per run (the numbers behind the graphs)
  summary.md     the same as a Markdown table, and the stall reduction
"""
import argparse
import csv
import json
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent

# Colors (a validated categorical pair; text never wears them).
FIXED, ADAPTIVE = "#257de0", "#f47230"
SURFACE, INK, INK2 = "#ffffff", "#191919", "#666666"
GRID, AXIS, STALL = "#e7e7e7", "#c2c2c2", "#d6d6d6"
MODES = {"fixed:high": ("fixed T4", FIXED), "adaptive": ("adaptive", ADAPTIVE)}
TIERS = ["T0", "T1", "T2", "T3", "T4"]


# ---- Reading the runs ----

def read_rows(path):
    """A run's CSV as dicts, with numbers as floats (None if empty)."""
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        for k, v in r.items():
            if k != "tier":
                r[k] = float(v) if v not in ("", None) else None
    return rows


def percentile(xs, p):
    """The p-th percentile, interpolated; None for no values."""
    xs = sorted(xs)
    if not xs:
        return None
    i = (len(xs) - 1) * p / 100
    lo, hi = int(i), min(int(i) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (i - lo)


def summarize_run(rows):
    """The numbers one run is judged by."""
    def nums(key):
        return [r[key] for r in rows if r.get(key) is not None]

    seconds = len(rows)
    stall_ms = sum(nums("stall_ms"))
    probes = nums("probe_ms")
    tiers = []
    for r in rows:
        if r["tier"] and (not tiers or tiers[-1] != r["tier"]):
            tiers.append(r["tier"])
    return {
        "seconds": seconds,
        "kbps": statistics.mean(nums("kbps")) if nums("kbps") else 0,
        "fps": statistics.mean(nums("fps")) if nums("fps") else 0,
        "stall_pct": 100 * stall_ms / (1000 * seconds) if seconds else 0,
        "stalls": int(sum(nums("stalls"))),
        "loss_pct": statistics.mean(nums("loss_pct")) if nums("loss_pct") else 0,
        "rtt_ms": statistics.median(nums("rtt_ms")) if nums("rtt_ms") else 0,
        "probe_p50_ms": percentile(probes, 50),
        "probe_p95_ms": percentile(probes, 95),
        "probes": len(probes),
        "probes_lost": int(sum(nums("probes_lost"))),
        "tiers": " > ".join(tiers),
    }


def load(results, scenarios_file):
    """Every run found, in scenarios.json order: a list of (scenario, mode,
    rows, summary)."""
    cfg = json.loads(Path(scenarios_file).read_text(encoding="utf-8"))
    runs = []
    for s in cfg["scenarios"]:
        for mode in cfg["modes"]:
            path = results / f"{s['name']}_{mode.replace(':', '-')}.csv"
            if path.exists():
                rows = read_rows(path)
                runs.append((s, mode, rows, summarize_run(rows)))
    return runs


def reductions(runs):
    """Per scenario, how much less adaptive stalled than fixed, in %."""
    by = {}
    for s, mode, _, sm in runs:
        by.setdefault(s["name"], {})[mode] = sm["stall_pct"]
    out = {}
    for name, m in by.items():
        f, a = m.get("fixed:high"), m.get("adaptive")
        if f is not None and a is not None and f > 0:
            out[name] = 100 * (f - a) / f
    return out


# ---- Writing the summary ----

def fmt(x, digits=0):
    return "" if x is None else f"{x:.{digits}f}"


def write_summary(runs, results):
    keys = ["kbps", "fps", "stall_pct", "stalls", "loss_pct", "rtt_ms", "probe_p50_ms", "probe_p95_ms",
            "probes", "probes_lost", "tiers"]
    with open(results / "summary.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["scenario", "mode", "seconds"] + keys)
        for s, mode, _, sm in runs:
            w.writerow([s["name"], mode, sm["seconds"]] + [
                fmt(sm[k], 1) if isinstance(sm[k], float) else ("" if sm[k] is None else sm[k]) for k in keys])

    red = reductions(runs)
    lines = ["| Scenario | Mode | Stalled | Stalls | Bitrate | FPS | Input-to-photon p50 / p95 | Probes lost | Tiers |",
             "|---|---|---|---|---|---|---|---|---|"]
    for s, mode, _, sm in runs:
        p = f"{fmt(sm['probe_p50_ms'])} / {fmt(sm['probe_p95_ms'])} ms" if sm["probes"] else "none got through"
        lines.append(f"| {s.get('label', s['name'])} | {MODES.get(mode, (mode,))[0]} | {sm['stall_pct']:.1f}% | "
                     f"{sm['stalls']} | {sm['kbps'] / 1000:.2f} Mbps | {sm['fps']:.0f} | {p} | "
                     f"{sm['probes_lost']} of {sm['probes'] + sm['probes_lost']} | {sm['tiers']} |")
    lines += ["", "Stall reduction, adaptive vs fixed T4 (share of time stalled):", ""]
    for s in dict.fromkeys(r[0]["name"] for r in runs):
        label = next(r[0].get("label", s) for r in runs if r[0]["name"] == s)
        lines.append(f"- {label}: " + (f"{red[s]:.0f}% less" if s in red else "no stalls with fixed T4"))
    (results / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return red


# ---- Graphs ----

def setup_matplotlib():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({
        "font.family": "sans-serif", "font.size": 10, "text.color": INK,
        "axes.edgecolor": AXIS, "axes.labelcolor": INK2, "axes.titlecolor": INK, "axes.titlesize": 11,
        "axes.titleweight": "bold", "axes.titlelocation": "left", "axes.grid": True, "axes.grid.axis": "y",
        "grid.color": GRID, "grid.linewidth": 1, "grid.linestyle": "-", "axes.axisbelow": True,
        "xtick.color": INK2, "ytick.color": INK2, "xtick.labelcolor": INK2, "ytick.labelcolor": INK2,
        "axes.spines.top": False, "axes.spines.right": False, "figure.facecolor": SURFACE,
        "axes.facecolor": SURFACE, "legend.frameon": False, "savefig.dpi": 200,
    })
    return plt


def rounded_column(ax, x, width, height, color, radius_px=4):
    """A column from 0 to height, rounded at the data end, square at the
    baseline. The radius is in pixels, so it looks the same on any axes."""
    from matplotlib.patches import PathPatch
    from matplotlib.path import Path as MPath
    if height <= 0:
        return
    inv = ax.transData.inverted()
    (x0, y0), (x1, y1) = inv.transform([(0, 0), (radius_px * ax.figure.dpi / 72, radius_px * ax.figure.dpi / 72)])
    rx, ry = min(abs(x1 - x0), width / 2), min(abs(y1 - y0), height)
    left, right = x - width / 2, x + width / 2
    verts = [(left, 0), (left, height - ry), (left, height), (left + rx, height), (right - rx, height),
             (right, height), (right, height - ry), (right, 0), (left, 0)]
    codes = [MPath.MOVETO, MPath.LINETO, MPath.CURVE3, MPath.CURVE3, MPath.LINETO, MPath.CURVE3, MPath.CURVE3,
             MPath.LINETO, MPath.CLOSEPOLY]
    ax.add_patch(PathPatch(MPath(verts, codes), facecolor=color, edgecolor="none", zorder=3))


def paired_columns(plt, runs, value, title, unit, path, note=None, missing="none"):
    """Fixed and adaptive columns side by side, one pair per scenario, with
    the value on each cap."""
    scen = list(dict.fromkeys(r[0]["name"] for r in runs))
    labels = [next(r[0].get("label", n) for r in runs if r[0]["name"] == n) for n in scen]
    vals = {(r[0]["name"], r[1]): value(r[3]) for r in runs}
    top = max([v for v in vals.values() if v is not None] + [1]) * 1.18

    fig, ax = plt.subplots(figsize=(9, 4.2))
    fig.subplots_adjust(left=0.08, right=0.98, top=0.80, bottom=0.17)
    ax.set_xlim(-0.6, len(scen) - 0.4)
    ax.set_ylim(0, top)
    fig.canvas.draw()  # fixes the layout, so sizes in inches can be turned into data units
    per_inch = (len(scen) + 0.2) / (ax.get_position().width * fig.get_figwidth())  # x data units per inch
    width = min(0.3, 0.25 * per_inch)  # columns at most 1/4 inch wide
    gap = 0.03 * per_inch  # a thin gap between the pair
    for i, name in enumerate(scen):
        for j, mode in enumerate(MODES):
            x = i + (j - 0.5) * (width + gap)
            v = vals.get((name, mode))
            if v is None:
                if (name, mode) in vals:
                    ax.text(x, top * 0.02, missing, rotation=90, ha="center", va="bottom", fontsize=8, color=INK2)
                continue
            rounded_column(ax, x, width, v, MODES[mode][1])
            ax.text(x, v + top * 0.015, f"{v:.0f}" if v >= 10 else f"{v:.1f}", ha="center", va="bottom",
                    fontsize=8.5, color=INK)
    ax.set_xticks(range(len(scen)), labels)
    ax.tick_params(axis="x", length=0)
    ax.set_ylabel(unit)
    fig.suptitle(title, x=0.08, y=0.97, ha="left", fontsize=12, fontweight="bold", color=INK)
    if note:
        fig.text(0.08, 0.875, note, fontsize=9, color=INK2)
    handles = [plt.Line2D([], [], marker="s", ls="", markersize=9, color=c, label=l) for l, c in MODES.values()]
    fig.legend(handles=handles, loc="upper right", bbox_to_anchor=(0.98, 0.99), ncol=2, fontsize=9,
               handletextpad=0.3, labelcolor=INK2)
    fig.savefig(path)
    plt.close(fig)


def small_multiples(plt, runs, path, title, draw, ylabel, legend=True):
    scen = list(dict.fromkeys(r[0]["name"] for r in runs))
    cols = 3
    rows_n = (len(scen) + cols - 1) // cols
    height = 2.6 * rows_n + 1.2  # inches: the panels, the title band and the x-axis band
    fig, axes = plt.subplots(rows_n, cols, figsize=(11, height), sharex=True, squeeze=False)
    fig.subplots_adjust(left=0.07, right=0.98, top=1 - 0.75 / height, bottom=0.55 / height,
                        hspace=0.45, wspace=0.18)
    for ax in axes.flat[len(scen):]:
        ax.set_visible(False)
    for ax, name in zip(axes.flat, scen):
        mine = [r for r in runs if r[0]["name"] == name]
        ax.set_title(mine[0][0].get("label", name), fontsize=10)
        draw(ax, mine)
    for ax in axes[:, 0]:
        ax.set_ylabel(ylabel)
    for ax in axes[-1, :]:
        ax.set_xlabel("seconds into the run")
    fig.suptitle(title, x=0.07, ha="left", fontsize=12, fontweight="bold", color=INK)
    if legend:
        handles = [plt.Line2D([], [], lw=2, color=c, label=l) for l, c in MODES.values()]
        fig.legend(handles=handles, loc="upper right", ncol=2, fontsize=9, labelcolor=INK2)
    fig.savefig(path)
    plt.close(fig)


def plot_all(runs, results):
    plt = setup_matplotlib()
    paired_columns(plt, runs, lambda sm: sm["stall_pct"], "Share of time the video was stalled",
                   "% of the run", results / "stalls.png",
                   note="A stall: no new frame for over 200 ms. Lower is better.")
    paired_columns(plt, runs, lambda sm: sm["probe_p95_ms"], "Input-to-photon latency, 95th percentile",
                   "ms", results / "latency.png",
                   note="Key press to the change on screen; probes every 2s. Lower is better.",
                   missing="no probe got through")

    def bitrate(ax, mine):
        for _, mode, rows, _ in mine:
            ts = [r["t_s"] for r in rows if r["kbps"] is not None]
            ax.plot(ts, [r["kbps"] / 1000 for r in rows if r["kbps"] is not None], lw=2,
                    color=MODES[mode][1], solid_capstyle="round", solid_joinstyle="round")
        ax.set_ylim(0, 7)
    small_multiples(plt, runs, results / "bitrate.png", "Video bitrate received", bitrate, "Mbps")

    def tiers(ax, mine):
        for _, mode, rows, _ in mine:
            if mode != "adaptive":
                continue
            for r in rows:  # stalled time, as a wash behind the line
                if r["stall_ms"]:
                    ax.axvspan(r["t_s"] - 1, r["t_s"], color=STALL, alpha=min(1, r["stall_ms"] / 1000), lw=0)
            ts = [r["t_s"] for r in rows if r["tier"]]
            ax.step(ts, [TIERS.index(r["tier"]) for r in rows if r["tier"]], where="post", lw=2,
                    color=ADAPTIVE, solid_capstyle="round")
        ax.set_ylim(-0.4, 4.4)
        ax.set_yticks(range(5), TIERS)
    small_multiples(plt, runs, results / "tiers.png", "Adaptive: quality tier over time (gray: stalled)",
                    tiers, "tier", legend=False)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--results", default=HERE / "results", type=Path)
    parser.add_argument("--scenarios", default=HERE / "scenarios.json", type=Path)
    args = parser.parse_args(argv)
    runs = load(args.results, args.scenarios)
    if not runs:
        raise SystemExit(f"no runs in {args.results}: run bench/run_benchmark.py first")
    red = write_summary(runs, args.results)
    plot_all(runs, args.results)
    print(f"{len(runs)} runs: wrote summary.csv, summary.md, stalls.png, latency.png, bitrate.png, tiers.png "
          f"in {args.results}")
    for s, mode, _, sm in runs:
        if mode == "adaptive" and s["name"] in red:
            print(f"  {s.get('label', s['name'])}: adaptive stalled {red[s['name']]:.0f}% less than fixed T4")


if __name__ == "__main__":
    main()
