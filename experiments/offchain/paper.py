"""Validate the paired five-seed matrix and reproduce the paper's comparisons."""
import argparse
import csv
import itertools
import math
import statistics
from collections import defaultdict
from pathlib import Path

from plot_throughput import DISTRIBUTIONS, load_sweep, plt

STYLES = {
    "PipePay": ("#0072B2", "o", "-"),
    "ScutumPay": ("#C24C00", "s", "--"),
    "Garou": ("#008061", "^", "-."),
    "HyperPay": ("#805499", "D", ":"),
}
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
        for dist, load, x, scheme in itertools.product(DISTRIBUTIONS, RATES.values(), xs, STYLES):
            n, e = (x, 30) if sweep == "nodes" else (200, x)
            key = sweep, dist, load, n, e, scheme
            group = groups[key]
            check(set(group) == set(range(1, 6)), f"Incomplete group {key}")
            out[key] = {k: statistics.mean(row[k] for row in group.values()) for k in group[1] if all(k in r for r in group.values())}
            out[key]["sd_tps"] = statistics.stdev(row["tps"] for row in group.values())
    return out


def plot(summary, sweep, folder):
    xs = SWEEPS[sweep]
    plt.rcParams.update({"font.size": 8, "pdf.fonttype": 42, "axes.linewidth": .6,
                         "axes.spines.top": False, "axes.spines.right": False})
    fig, axes = plt.subplots(3, 3, sharex=True, sharey="row", figsize=(7.1, 4.12))
    fig.subplots_adjust(left=.092, right=.948, top=.852, bottom=.114, wspace=.12, hspace=.20)
    for i, rate in enumerate(RATES.values()):
        for j, dist in enumerate(DISTRIBUTIONS):
            ax = axes[i, j]
            ax.grid(axis="y", color="#d9dee4", lw=.5)
            ax.tick_params(length=2.5, pad=3, labelsize=7.5)
            if i == 0:
                ax.set_title(dist.capitalize(), fontsize=9, weight="semibold", pad=5)
            if j == 0:
                ax.set_ylabel("Committed TPS", fontsize=7.5, labelpad=4)
            if j == 2:
                ax.text(1.04, .5, f"{rate:,} offered/s", rotation=-90, va="center",
                        ha="left", transform=ax.transAxes, fontsize=8, weight="semibold")
            if sweep == "period":
                ax.set_xscale("log")
                ax.minorticks_off()
                ax.set_xlim(1.66, 72)
            ax.set_xticks(xs, labels=xs)
            ax.margins(x=.055, y=.12)
            for name, (color, marker, style) in STYLES.items():
                points = [(x, 30) if sweep == "nodes" else (200, x) for x in xs]
                data = [summary[sweep, dist, rate, n, e, name] for n, e in points]
                ax.errorbar(xs, [r["tps"] for r in data], yerr=[r["sd_tps"] for r in data],
                            fmt=marker, linestyle=style, color=color, markerfacecolor="white",
                            markersize=3.5, capsize=1.7, elinewidth=.75, linewidth=1.15,
                            label=name, markeredgewidth=.9)
    fig.legend(*axes[0, 0].get_legend_handles_labels(), loc="upper center", ncol=4,
               fontsize=8.5, frameon=False, borderaxespad=.1, columnspacing=2.2)
    fig.text(.53, .012, "Participants" if sweep == "nodes" else "Trading window (s, log scale)",
             ha="center", fontsize=8.5)
    fig.savefig(folder / f"performance_summary_{sweep}.pdf", metadata={"CreationDate": None})
    plt.close(fig)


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
    for sweep in SWEEPS:
        plot(summary, sweep, args.out)
    print("Verified 1,620 unique runs. Shared sweep intersection counted once per panel.")
    print("Uniform 5,000/s, n=300, e=30 s")
    for name in STYLES:
        r = summary["nodes", "uniform", 5000, 300, 30, name]
        print(name, *(f"{k}={v:.4f}" for k, v in r.items()))


if __name__ == "__main__":
    main()
