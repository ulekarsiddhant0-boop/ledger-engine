"""Render PNG charts from a ledger benchmark summary.json file."""

import argparse
from collections import defaultdict
import json
import math
from pathlib import Path
from statistics import median

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D


STRATEGIES = {
    "rowlock": ("Ordered row locks", "#0072B2", "o", "-"),
    "serializable": ("Serializable", "#D55E00", "s", "-"),
    "groupcommit": ("Group commit", "#009E73", "^", "-"),
    "splitting": ("Balance splitting", "#A64D79", "D", "-"),
    "broken": ("Broken baseline", "#545B65", "x", "--"),
}
WORKLOADS = {"transfers": "Transfers", "payouts": "Payouts", "mixed": "Mixed operations"}
MIB = 1024**2


def load_summary(path):
    with path.open(encoding="utf-8-sig") as source:
        summary = json.load(source)
    if not isinstance(summary, dict) or summary.get("version") != 1:
        raise ValueError("Unsupported benchmark summary version")
    cases = summary.get("cases")
    if not isinstance(cases, list) or not cases:
        raise ValueError("The benchmark summary contains no measured cases")
    seen = set()
    for case in cases:
        strategy, workload = case["strategy"], case["workload"]
        theta, workers, repeat = case["theta"], case["workers"], case["repeat"]
        if strategy not in STRATEGIES or workload not in WORKLOADS:
            raise ValueError(f"Unknown benchmark strategy or workload in {case['case_id']}")
        if (type(theta) not in (int, float) or not 0 <= theta <= 2
                or type(workers) is not int or workers < 1 or type(repeat) is not int or repeat < 1):
            raise ValueError(f"Invalid benchmark dimensions in {case['case_id']}")
        if (type(case["requests"]) is not int or type(case["successes"]) is not int
                or not 0 <= case["successes"] <= case["requests"]):
            raise ValueError(f"Invalid request counts in {case['case_id']}")
        key = (workload, theta, workers, strategy, repeat)
        if key in seen:
            raise ValueError(f"Duplicate benchmark observation in {case['case_id']}")
        seen.add(key)
    return summary


def number(case, *fields):
    value = case
    for field in fields:
        if not isinstance(value, dict):
            raise ValueError(f"Invalid measurement group {'.'.join(fields)} in {case['case_id']}")
        value = value.get(field)
        if value is None:
            return None
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError(f"Invalid measurement {'.'.join(fields)} in {case['case_id']}")
    return value


def measure(*fields, divisor=1):
    def value(case):
        measured = number(case, *fields)
        return None if measured is None else measured / divisor

    return value


def non_success_rate(case):
    requests = case["requests"]
    return 100 * (requests - case["successes"]) / requests if requests else None


def per_request(*fields):
    def value(case):
        count = number(case, *fields)
        requests = case["requests"]
        return 100 * count / requests if count is not None and requests else None

    return value


def pool_acquisition_ms(case):
    ns = number(case, "db", "pool_acquisition_ns")
    count = number(case, "db", "pool_acquisitions")
    return ns / count / 1_000_000 if count and ns is not None else None


def relation_growth_mib(case):
    before = number(case, "db", "relation_bytes_before")
    after = number(case, "db", "relation_bytes_after")
    return (after - before) / MIB if before is not None and after is not None else None


VIEWS = {
    "throughput": (
        "Throughput",
        "Requests per second",
        (
            ("Completed requests", measure("requests_per_second")),
            ("Successful requests", measure("successes_per_second")),
        ),
    ),
    "latency": (
        "Request latency",
        "Milliseconds",
        tuple((p.upper(), measure("latency_ns", p, divisor=1_000_000)) for p in ("p50", "p95", "p99")),
    ),
    "errors-retries": (
        "Outcomes and retries",
        "Count per 100 requests",
        (
            ("Rejected or failed requests", non_success_rate),
            ("Serialization retries", per_request("db", "serialization_retries")),
            ("Deadlock retries", per_request("db", "deadlock_retries")),
            ("Retry budgets exhausted", per_request("db", "retry_exhausted")),
        ),
    ),
    "resources": (
        "Resource measurements",
        "",
        (
            ("Relation growth (MiB)", relation_growth_mib),
            ("Go allocations (MiB)", measure("process", "go_allocated_bytes", divisor=MIB)),
            ("Final Go heap (MiB)", measure("process", "go_heap_bytes_after", divisor=MIB)),
            ("Mean pool acquisition (ms)", pool_acquisition_ms),
        ),
    ),
}


def draw_series(axis, by_strategy, workers, value):
    has_measurements = False
    lowest = 0
    for key, (_, color, marker, line) in STRATEGIES.items():
        samples = defaultdict(list)
        for case in by_strategy.get(key, []):
            observation = value(case)
            if observation is not None:
                samples[case["workers"]].append(observation)
        if not samples:
            continue
        has_measurements = True
        locations = sorted(samples)
        middles = [median(samples[w]) for w in locations]
        minima = [min(samples[w]) for w in locations]
        maxima = [max(samples[w]) for w in locations]
        lowest = min(lowest, *minima)
        errors = [
            [middle - low for middle, low in zip(middles, minima)],
            [high - middle for middle, high in zip(middles, maxima)],
        ]
        axis.errorbar(locations, middles, yerr=errors, color=color, marker=marker,
                      linestyle=line, linewidth=1.5, markersize=5, capsize=3, clip_on=False)
    axis.set_xticks(workers)
    if not has_measurements:
        axis.text(0.5, 0.5, "No measurements", transform=axis.transAxes,
                  ha="center", va="center", color="#545B65")
        axis.set_yticks([])
    elif lowest == 0:
        axis.set_ylim(bottom=0)
    axis.grid(axis="y", alpha=0.2)


def plot_workload(workload, cases, summary, output_dir, source_name):
    grouped = defaultdict(lambda: defaultdict(list))
    for case in cases:
        grouped[case["theta"]][case["strategy"]].append(case)
    thetas = sorted(grouped)
    present = {case["strategy"] for case in cases}
    legend = [Line2D([0], [0], color=color, marker=marker, linestyle=line, label=label)
              for key, (label, color, marker, line) in STRATEGIES.items() if key in present]
    workers_by_theta = {theta: sorted({case["workers"] for case in cases if case["theta"] == theta})
                        for theta in thetas}
    for slug, (title, unit, measures) in VIEWS.items():
        fig, axes = plt.subplots(len(thetas), len(measures), squeeze=False,
                                 figsize=(3.6 * len(measures), 2.7 * len(thetas) + 1.1), layout="constrained")
        completion = "" if summary.get("complete") else " (partial run)"
        fig.suptitle(f"{title} · {WORKLOADS[workload]}{completion}", fontsize=16, fontweight="bold")
        for row, theta in enumerate(thetas):
            for col, (metric, value) in enumerate(measures):
                axis = axes[row, col]
                draw_series(axis, grouped[theta], workers_by_theta[theta], value)
                if len(thetas) == 1:
                    axis.set_title(f"{metric}\nZipf exponent {theta:g}", fontsize=10)
                elif row == 0:
                    axis.set_title(metric, fontsize=10)
                if col == 0:
                    labels = [unit] if unit else []
                    if len(thetas) > 1:
                        labels.insert(0, f"Zipf exponent {theta:g}")
                    axis.set_ylabel("\n".join(labels))
                if row == len(thetas) - 1:
                    axis.set_xlabel("Concurrent workers")
        legend_columns = 3 if len(measures) == 2 else 5
        fig.legend(handles=legend, loc="outside lower center", ncol=min(legend_columns, len(legend)),
                   frameon=False, title_fontsize=9,
                   title="Markers show the median of measured repeats. Bars span the observed range.")
        path = output_dir / f"{slug}-{workload}.png"
        description = f"Source {source_name}, benchmark started {summary.get('started_at', 'unknown')}"
        fig.savefig(path, dpi=160, metadata={"Description": description})
        plt.close(fig)
        print(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path, help="summary.json produced by the benchmark runner")
    parser.add_argument("--output", type=Path, help="chart directory (defaults to plots beside the summary)")
    args = parser.parse_args()
    output_dir = args.output or args.summary.parent / "plots"
    try:
        summary = load_summary(args.summary)
        output_dir.mkdir(exist_ok=True, parents=True)
        for workload in WORKLOADS:
            cases = [case for case in summary["cases"] if case["workload"] == workload]
            if cases:
                plot_workload(workload, cases, summary, output_dir, args.summary.name)
    except (OSError, ValueError, TypeError, KeyError) as error:
        parser.exit(1, f"Could not plot benchmark results. {error}\n")


if __name__ == "__main__":
    main()
