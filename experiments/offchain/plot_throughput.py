import argparse
import csv
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

SCHEMES = {
    "ScutumPay": ("#1f77b4", "o"),
    "Garou": ("#ff7f0e", "s"),
    "HyperPay": ("#2ca02c", "^"),
    "PipePay": ("#d62728", "D"),
}
DISTRIBUTIONS = ("uniform", "gaussian", "poisson")
CONFIG_COLUMNS = (
    "build_sha256", "platform", "go_version", "host", "epochs", "link_mbps",
    "full_duplex", "link_queue_ns", "max_drain_ns", "workers", "cpu_queue",
    "pipeline", "pre_settlement", "repeats_per_seed",
)
LATENCY_LABELS = {
    "receipt": "Payer receipt",
    "recipient": "Recipient proof",
    "commit": "Commit",
}
METRICS = {"tps": ("avg_tps", "Committed payments/s", None)}
for stage, label in LATENCY_LABELS.items():
    for percentile in ("p50", "p95", "p99"):
        METRICS[f"{stage}-{percentile}"] = (
            f"{stage}_{percentile}_ms", f"{label} latency {percentile.upper()} (ms)",
            f"{stage}_samples",
        )


def load_sweep(paths, sweep):
    rows = []
    required = set(CONFIG_COLUMNS) | {
        "experiment", "scheme", "distribution", "load_level", "offered_tps",
        "total_tx_per_epoch", "n", "e", "planned", "offered", "finished_total",
        "rejected", "unresolved", "status", "avg_tps", "seed", "repeat",
        "first_seed", "seed_count", "initial_balance", "run_id",
    }
    for path in paths:
        with open(path, newline="", encoding="utf-8") as source:
            reader = csv.DictReader(source)
            missing = required - set(reader.fieldnames or ())
            if missing:
                raise ValueError(f"{path} is missing columns: {', '.join(sorted(missing))}")
            matches = [row for row in reader if row["experiment"] == sweep]
            if not matches:
                raise ValueError(f"{path} contains no {sweep!r} sweep rows")
            rows.extend(matches)
    seen = set()
    seeds = set()
    workloads = {}
    traces = {}
    for row in rows:
        if row["scheme"] not in SCHEMES or row["distribution"] not in DISTRIBUTIONS:
            raise ValueError(f"Unexpected protocol or distribution in {row['run_id']}")
        first_seed, seed_count, repeats = (int(row[column]) for column in ("first_seed", "seed_count", "repeats_per_seed"))
        seed, repeat = int(row["seed"]), int(row["repeat"])
        if not first_seed <= seed < first_seed + seed_count or not 1 <= repeat <= repeats:
            raise ValueError(f"Seed or repeat outside planned campaign in {row['run_id']}")
        seeds.update(range(first_seed, first_seed + seed_count))
        case = tuple(row[column] for column in ("distribution", "load_level", "n", "e"))
        key = (*case, row["scheme"], seed, repeat)
        if key in seen:
            raise ValueError(f"Duplicate run key {key}")
        seen.add(key)
        planned = int(row["total_tx_per_epoch"]) * int(row["epochs"])
        per_epoch = int(row["total_tx_per_epoch"])
        workload = (per_epoch, int(row["initial_balance"]))
        if workloads.setdefault(case, workload) != workload:
            raise ValueError(f"Inconsistent payment count or starting balance in {row['run_id']}")
        if int(row["planned"]) != planned or not math.isclose(
            float(row["offered_tps"]) * float(row["e"]), per_epoch,
            rel_tol=1e-9, abs_tol=1e-3,
        ):
            raise ValueError(f"Inconsistent configured load in {row['run_id']}")
        if int(row["offered"]) != sum(int(row[field]) for field in ("finished_total", "rejected", "unresolved")):
            raise ValueError(f"Inconsistent payment counts in {row['run_id']}")
        if row["status"] not in ("ok", "failed") or (row["status"] == "ok" and not row["avg_tps"]):
            raise ValueError(f"Invalid status or rate in {row['run_id']}")
        trace = row.get("trace_sha256")
        if row["status"] == "ok" and trace:
            trace_key = (*case, seed)
            if traces.setdefault(trace_key, trace) != trace:
                raise ValueError(f"Unmatched payment trace for the same seed in {row['run_id']}")
    if len({tuple(row[column] for column in CONFIG_COLUMNS) for row in rows}) != 1:
        raise ValueError("The sweep mixes binary builds, hosts, or experimental settings")
    fixed = "e" if sweep == "nodes" else "n"
    if len({row[fixed] for row in rows}) != 1:
        raise ValueError(f"Expected one fixed {fixed} value for {sweep!r}")
    repeat_count = int(rows[0]["repeats_per_seed"])
    expected = {(seed, repeat) for seed in seeds for repeat in range(1, repeat_count + 1)}
    return rows, expected


def summarize(runs, expected, column, sample_column):
    by_run = {(int(run["seed"]), int(run["repeat"])): run for run in runs}
    missing = len(expected - by_run.keys())
    failed = sum(run["status"] == "failed" for run in runs)
    no_samples = 0
    by_seed = defaultdict(list)
    for (seed, _), run in by_run.items():
        if run["status"] == "failed":
            continue
        if sample_column is not None and int(run[sample_column]) == 0:
            no_samples += 1
            continue
        if not run[column]:
            raise ValueError(f"Missing {column} for run {run['run_id']}")
        value = float(run[column])
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"Invalid {column} for run {run['run_id']}")
        by_seed[seed].append(value)
    if missing or failed or no_samples:
        return math.nan, math.nan, (failed, missing, no_samples)
    means = [statistics.mean(values) for values in by_seed.values()]
    sd = statistics.stdev(means) if len(means) > 1 else 0
    return statistics.mean(means), sd, (0, 0, 0)


def plot(rows, expected, sweep, output, metric):
    column, axis_label, sample_column = METRICS[metric]
    if any(column not in row or (sample_column is not None and sample_column not in row) for row in rows):
        raise ValueError(f"The CSV does not contain the columns required for {metric!r}")
    labels = {}
    groups = defaultdict(list)
    x_field = "n" if sweep == "nodes" else "e"
    for row in rows:
        label = row["load_level"]
        rate = float(row["offered_tps"])
        if label in labels and labels[label] != rate:
            raise ValueError(f"Load label {label!r} maps to several offered rates")
        labels[label] = rate
        groups[label, row["distribution"], row["scheme"], float(row[x_field])].append(row)
    exclusions = [0, 0, 0]
    present = [scheme for scheme in SCHEMES if any(row["scheme"] == scheme for row in rows)]
    loads = sorted(labels, key=labels.get)
    distributions = [d for d in DISTRIBUTIONS if any(row["distribution"] == d for row in rows)]
    fig, axes = plt.subplots(len(loads), len(distributions), figsize=(4.2 * len(distributions), 3.0 * len(loads)), squeeze=False)
    for i, load in enumerate(loads):
        for j, distribution in enumerate(distributions):
            ax = axes[i, j]
            x_values = sorted({
                x for label, dist, _, x in groups
                if label == load and dist == distribution
            })
            for scheme_index, scheme in enumerate(present):
                color, marker = SCHEMES[scheme]
                values, errors = [], []
                for x in x_values:
                    runs = groups.get((load, distribution, scheme, x), [])
                    value, sd, unavailable = summarize(runs, expected, column, sample_column)
                    values.append(value)
                    errors.append(sd)
                    for issue_index, (count, mark) in enumerate(zip(unavailable, ("x", "+", "|"))):
                        if count:
                            exclusions[issue_index] += count
                            offset = 0.025 + 0.037 * scheme_index + 0.011 * issue_index
                            ax.plot(x, offset, mark, transform=ax.get_xaxis_transform(), color=color, clip_on=False)
                if any(math.isfinite(v) for v in values):
                    ax.errorbar(x_values, values, yerr=errors, label=scheme, marker=marker, color=color, capsize=3)
                elif x_values:
                    ax.plot([], [], label=scheme, marker=marker, color=color)
            ax.set_title(f"{distribution.capitalize()} · {labels[load]:g} offered TPS")
            ax.set_xlabel("Participants" if sweep == "nodes" else "Trading window (s)")
            ax.set_ylabel(axis_label)
            ax.set_xticks(x_values)
            ax.grid(alpha=0.3)
            if ax.get_legend_handles_labels()[0]:
                ax.legend(fontsize=8)
    note = "Mean of per-seed means ± sample SD across seeds."
    symbols = [("× failed", exclusions[0]), ("+ missing", exclusions[1]), ("| no latency samples", exclusions[2])]
    if any(exclusions):
        note += "\n" + " · ".join(label for label, count in symbols if count)
    fig.text(0.5, 0.01, note, ha="center", fontsize=8)
    fig.tight_layout(rect=(0, 0.065 if any(exclusions) else 0.045, 1, 1))
    fig.savefig(output, bbox_inches="tight")
    if any(exclusions):
        failed, missing, no_samples = exclusions
        print(f"Excluded points in {output}: {failed} failed runs, {missing} missing runs, "
              f"{no_samples} runs without latency samples. Inspect the CSV or JSONL for details.", file=sys.stderr)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description="Plot throughput or latency from repeated seeded benchmark runs.")
    parser.add_argument("csv", type=Path, nargs="+")
    parser.add_argument("--sweep", required=True, choices=("nodes", "period"))
    parser.add_argument("--metric", choices=tuple(METRICS), default="tps")
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    rows, expected = load_sweep(args.csv, args.sweep)
    plot(rows, expected, args.sweep, args.out, args.metric)


if __name__ == "__main__":
    main()
