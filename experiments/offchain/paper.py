"""Validate the paired five-seed matrix and reproduce the paper's comparisons."""
import argparse
import csv
import itertools
import math
import statistics
from collections import defaultdict
from pathlib import Path

from matplotlib.ticker import MaxNLocator

from plot_throughput import DISTRIBUTIONS, SCHEMES, load_sweep, plt

SWEEPS = {"nodes": [20, 50, 100, 200, 300], "period": [2, 5, 10, 30, 60]}
RATES = {"light": 1000, "medium": 3000, "heavy": 5000}
STAGES = ("receipt", "recipient", "commit")
QUANTILES = ("p50", "p95", "p99")
SETTINGS = {"epochs": "5", "link_mbps": "20", "full_duplex": "true",
            "link_queue_ns": "2000000000", "max_drain_ns": "120000000000",
            "workers": "1", "cpu_queue": "8192", "pipeline": "true",
            "pre_settlement": "true", "repeats_per_seed": "1"}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def metrics(row):
    run = row["run_id"]
    count = int(row["finished_total"])
    duration = float(row["virtual_seconds"])
    traffic = int(row["delivered_payload_bytes"])
    planned = int(row["planned"])
    check(row["status"] == "ok" and count > 0 and duration > 0, f"Unfinished run {run}")
    check(int(row["offered"]) == planned and int(row["initial_balance"]) == planned + 1,
          f"Unexpected workload or balance in {run}")
    check(int(row["unresolved"]) == 0 and int(row["queue_dropped"]) == 0,
          f"Inspect unresolved payments or link drops in {run}")
    tps = float(row["avg_tps"])
    # Both the elapsed time and the rate have six decimal places in the CSV.
    check(abs(count - tps * duration) <= 0.00000051 * (tps + duration),
          f"Incorrect whole-run throughput in {run}")
    result = dict(tps=tps, committed=count, rejected_pct=100 * int(row["rejected"]) / planned,
                  elapsed_s=duration, payload_B=traffic, bytes_per_commit=traffic/count,
                  aggregate_Mbps=8 * traffic / duration / 1e6,
                  max_link_wait_ms=float(row["max_queue_wait_ms"]))
    n = int(row["n"])
    result["capacity_pct"] = 100 * result["aggregate_Mbps"] / (n * (n-1) * float(row["link_mbps"]))
    for stage in STAGES:
        check(int(row[stage + "_samples"]) == count, f"Inspect latency sample counts in {run}")
        previous = 0
        for q in QUANTILES:
            name = f"{stage}_{q}_ms"
            v = float(row[name])
            check(math.isfinite(v) and v >= previous, f"Invalid latency in {run}")
            result[name] = previous = v
    if row["scheme"] == "PipePay":
        # Only the pipelined implementation starts windows back to back.
        result["final_drain_s"] = duration - int(row["epochs"]) * float(row["e"])
        # A uniform sender with c offers makes at least floor(2c/e) offers
        # in the first two seconds. Each window commits in one event.
        e = float(row["e"])
        if row["distribution"] == "uniform" and e > 2 and count == planned:
            per_window = int(row["total_tx_per_epoch"])
            first_two = (n - 1) * math.floor(2 * (per_window // (n - 1)) / e)
            if first_two > planned / 100 and result["commit_p99_ms"] < (2*e - 2)*1000:
                # Otherwise, if an earlier epoch remained pending at the
                # next close, >1% of samples would wait at least 2e-2 s.
                result["inferred_pending_at_close"] = per_window
    return result


def aggregate(paths):
    groups = defaultdict(dict)
    traces, runs, builds = {}, {}, set()
    for sweep, xs in SWEEPS.items():
        rows, seeds = load_sweep(paths, sweep)
        check(seeds == {(i, 1) for i in range(1, 6)}, "Expected one run per seed 1 through 5")
        for row in rows:
            rid = row["run_id"]
            builds.add(tuple(row[k] for k in ("build_sha256", "host", "go_version", "platform")))
            check(all(row[k] == v for k, v in SETTINGS.items()) and
                  row.get("pre_schedule", "original") == "original", f"Unexpected settings in {rid}")
            n, e = int(row["n"]), float(row["e"])
            rate, dist, scheme = float(row["offered_tps"]), row["distribution"], row["scheme"]
            check(rate == RATES[row["load_level"]], f"Unexpected rate in {rid}")
            check((sweep == "nodes" and e == 30 and n in xs) or
                  (sweep == "period" and n == 200 and e in xs), f"Unexpected grid in {rid}")
            seed = int(row["seed"])
            trace = row["trace_sha256"]
            check(len(trace) == 64 and traces.setdefault((dist, rate, n, e, seed), trace) == trace,
                  f"Trace mismatch in {rid}")
            # The two projections of (200, 30) must be copies of the same observation.
            data = {k: v for k, v in row.items() if k != "experiment"}
            check(rid and runs.setdefault(rid, data) == data, f"Conflicting run ID {rid}")
            key = sweep, dist, int(rate), n, int(e), scheme
            check(seed not in groups[key], f"Duplicate seed {seed} at {key}")
            groups[key][seed] = metrics(row)
    check(len(builds) == 1 and len(runs) == 1620 and len(set(traces.values())) == 405,
          "Expected one build and host, 1,620 runs and 405 distinct matched traces")
    out = {}
    for sweep, xs in SWEEPS.items():
        for dist, load, x, scheme in itertools.product(DISTRIBUTIONS, RATES.values(), xs, SCHEMES):
            n, e = (x, 30) if sweep == "nodes" else (200, x)
            key = sweep, dist, load, n, e, scheme
            group = groups[key]
            check(set(group) == set(range(1, 6)), f"Incomplete group {key}")
            out[key] = {k: statistics.mean(row[k] for row in group.values()) for k in group[1] if all(k in r for r in group.values())}
            for field in ["tps", *(f"{stage}_{q}_ms" for stage in STAGES for q in QUANTILES)]:
                out[key]["sd_" + field] = statistics.stdev(row[field] for row in group.values())
    return out


def setup_style():
    plt.rcParams.update({
        "font.family": "serif",
        "font.serif": ["Times New Roman", "Liberation Serif", "STIXGeneral", "DejaVu Serif"],
        "mathtext.fontset": "stix",
        "pdf.fonttype": 42, "ps.fonttype": 42,
        "font.size": 8, "axes.labelsize": 8, "xtick.labelsize": 7.3, "ytick.labelsize": 7.3,
        "axes.linewidth": .6, "axes.axisbelow": True, "axes.grid": True,
        "grid.linestyle": "--", "grid.color": "#aaaaaa", "grid.alpha": .72,
        "grid.linewidth": .45, "xtick.direction": "in", "ytick.direction": "in",
        "xtick.major.size": 2.4, "ytick.major.size": 2.4,
        "xtick.major.width": .55, "ytick.major.width": .55,
        "xtick.major.pad": 2.2, "ytick.major.pad": 2.2,
        "legend.framealpha": 1, "legend.edgecolor": "black", "legend.fancybox": False,
    })


def draw_series(ax, scheme, xs, values, deviations, *, payer=False, duration=False):
    color, marker = SCHEMES[scheme]
    # At the payer, PipePay and HyperPay can have exactly equal quantiles.
    # Outline the diamond so both markers remain visible at their true x,y.
    ring = payer and scheme == "PipePay"
    # ScutumPay and Garou often coincide over short windows.
    size = 5.0 if duration and scheme == "ScutumPay" else 3.4
    if duration and scheme == "Garou":
        size = 2.9
    if ring:
        size = 4.6 if duration else 6
    ax.errorbar(xs, values, yerr=deviations, fmt=marker, color=color,
                linestyle="-" if not ring else "--", linewidth=.85, markersize=size,
                markerfacecolor="none" if ring else color, markeredgewidth=.85 if ring else .5,
                elinewidth=.65, capsize=1.65, capthick=.65, label=scheme, barsabove=True)


def finish(fig, axes, output, legend_y):
    # One boxed legend per figure keeps the data and error bars unobstructed.
    handles, labels = axes[-1].get_legend_handles_labels()
    legend = fig.legend([h.lines[0] for h in handles], labels, loc="upper center",
                        bbox_to_anchor=(.514, legend_y), ncol=4, fontsize=8.6, borderpad=.28,
                        borderaxespad=0, columnspacing=1.9, handlelength=2.3, handletextpad=.55)
    legend.get_frame().set_linewidth(.6)
    fig.savefig(output, metadata={"CreationDate": None, "Creator": "PipePay"})
    plt.close(fig)


def plot(summary, sweep, folder, latency=False):
    xs = SWEEPS[sweep]
    field = "commit_p95_ms" if latency else "tps"
    scale = 1000 if latency else 1
    prefix = "latency" if latency else "performance"
    xlabel = "Number of nodes" if sweep == "nodes" else "Epoch duration (s)"
    ylabel = "P95 latency (s)" if latency else "TPS"
    fig, axes = plt.subplots(3, 3, sharey="row", figsize=(7.1, 4.22))
    fig.subplots_adjust(left=.078, right=.991, top=.928, bottom=.128, wspace=.245, hspace=.50)
    for i, rate in enumerate(RATES.values()):
        for j, dist in enumerate(DISTRIBUTIONS):
            ax = axes[i, j]
            points = [(x, 30) if sweep == "nodes" else (200, x) for x in xs]
            for name in SCHEMES:
                rows = [summary[sweep, dist, rate, n, e, name] for n, e in points]
                draw_series(ax, name, xs, [r[field] / scale for r in rows],
                            [r["sd_" + field] / scale for r in rows],
                            duration=latency and sweep == "period")
            ax.tick_params(labelleft=True)
            ax.set_xticks(xs)
            ax.margins(x=.05, y=.12)
            ax.yaxis.set_major_locator(MaxNLocator(nbins=4, min_n_ticks=3))
            if j == 0:
                ax.set_ylabel(ylabel, labelpad=3)
            panel = chr(ord("a") + 3*i + j)
            ax.text(.5, -.217, f"({panel}) {dist.capitalize()}, {rate:,} offers/s",
                    ha="center", va="top", fontsize=8.1, transform=ax.transAxes)
        if latency and sweep == "period":
            axes[i, 0].set_ylim(bottom=0)
    fig.text(.532, .006, xlabel, ha="center", va="bottom", fontsize=8.6)
    finish(fig, axes.flat, folder / f"{prefix}_summary_{sweep}.pdf", .994)


def plot_stages(summary, folder, by_window=False):
    fig, axes = plt.subplots(1, 3, figsize=(7.1, 2.04 if by_window else 1.76))
    fig.subplots_adjust(left=.083, right=.991, top=.822, bottom=.325 if by_window else .232, wspace=.36)
    labels = ("Payer receipt", "Payee proof", "Off-chain commitment")
    xs = SWEEPS["period"] if by_window else range(len(QUANTILES))
    for i, (ax, stage, label) in enumerate(zip(axes, STAGES, labels)):
        scale = 1000 if stage == "commit" else 1
        for scheme in SCHEMES:
            if by_window:
                data = [(summary["period", "uniform", 5000, 200, e, scheme], f"{stage}_p95_ms")
                        for e in xs]
            else:
                row = summary["nodes", "uniform", 5000, 300, 30, scheme]
                data = [(row, f"{stage}_{q}_ms") for q in QUANTILES]
            draw_series(ax, scheme, xs, [row[k] / scale for row, k in data],
                        [row["sd_" + k] / scale for row, k in data],
                        payer=stage == "receipt", duration=by_window)
        ax.set_xticks(xs, labels=xs if by_window else [q.upper() for q in QUANTILES])
        metric = "P95 latency" if by_window else "Latency"
        unit = "s" if scale == 1000 else "ms"
        ax.set_ylabel(f"{metric} ({unit})", labelpad=2)
        ax.margins(x=.066 if by_window else .105, y=.12)
        if by_window and stage == "commit":
            ax.set_ylim(bottom=0)
        if stage != "commit":
            ax.set_yscale("log")
            ticks = [100, 200, 500, 1000, 2000, 5000]
            ax.set_yticks(ticks, labels=[str(t) for t in ticks])
            ax.set_ylim(80, 6500)
            ax.minorticks_off()
        ax.text(.5, -.215, f"({chr(97+i)}) {label}", ha="center",
                va="top", fontsize=8.5, transform=ax.transAxes)
    if by_window:
        fig.text(.53, .014, "Epoch duration (s)", ha="center", va="bottom", fontsize=8.6)
    filename = "latency_stages_period.pdf" if by_window else "latency_percentiles.pdf"
    finish(fig, axes, folder / filename, .99)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", nargs="+", type=Path)
    parser.add_argument("--out", type=Path, default=Path("results/paper"))
    args = parser.parse_args()
    summary = aggregate(args.csv)
    args.out.mkdir(exist_ok=True, parents=True)
    with (args.out / "summary.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        columns = list(dict.fromkeys(k for row in summary.values() for k in row))
        writer.writerow(["experiment", "distribution", "offered_tps", "n", "e", "scheme", *columns])
        for key, row in summary.items():
            writer.writerow([*key, *(row.get(k, "") for k in columns)])
    setup_style()
    for sweep in SWEEPS:
        plot(summary, sweep, args.out)
        plot(summary, sweep, args.out, latency=True)
    plot_stages(summary, args.out)
    plot_stages(summary, args.out, by_window=True)
    print("Verified 1,620 unique runs. Shared sweep intersection counted once per panel.")
    print("Uniform 5,000/s, n=300, e=30 s")
    for name in SCHEMES:
        r = summary["nodes", "uniform", 5000, 300, 30, name]
        print(name, *(f"{k}={v:.4f}" for k, v in r.items()))


if __name__ == "__main__":
    main()
