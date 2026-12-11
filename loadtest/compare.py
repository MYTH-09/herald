import argparse
import csv
import json
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "loadtest" / "results"

STAGE_WINDOWS = {
    "100": (30, 60),
    "500": (102, 132),
    "1000": (174, 204),
}

MIN_GENERATION_RATIO = 0.99
MAX_ERROR_PERCENT = 0.1
MAX_API_P95_MS = 100
MIN_DELIVERY_RATIO = 0.99
MAX_BACKLOG_GROWTH_RATIO = 0.01


def read_json(path):
    return json.loads(path.read_text())


def read_samples(run_id):
    path = RESULTS_DIR / f"{run_id}-samples.csv"

    with path.open() as file:
        return list(csv.DictReader(file))


def get_workload_start(run_id):
    summary = read_json(RESULTS_DIR / f"{run_id}-summary.json")

    metric = summary["metrics"].get("workload_started_epoch_ms")

    if not metric:
        raise ValueError("Missing workload start timestamp")

    return metric["values"]["min"] / 1000


def analyse_stage(
    rate,
    api_metrics,
    samples,
    workload_start,
):
    window_start, window_end = STAGE_WINDOWS[rate]

    selected = [sample for sample in samples if window_start <= float(sample["epoch_seconds"]) - workload_start <= window_end]

    result = {
        "target_rps": int(rate),
        **api_metrics,
        "sustainable": False,
    }

    if len(selected) < 2:
        result["reason"] = "Insufficient samples"
        return result

    first = selected[0]
    last = selected[-1]

    elapsed = float(last["epoch_seconds"]) - float(first["epoch_seconds"])

    if elapsed < 20:
        result["reason"] = "Insufficient measurement duration"
        return result

    accepted = int(last["accepted_total"]) - int(first["accepted_total"])

    delivered = int(last["delivered"]) - int(first["delivered"])

    backlog_growth = int(last["unfinished"]) - int(first["unfinished"])

    delivery_rps = delivered / elapsed
    acceptance_rps = accepted / elapsed

    delivery_ratio = delivered / accepted if accepted > 0 else 0

    backlog_growth_ratio = max(0, backlog_growth) / accepted if accepted > 0 else 1

    checks = {
        "generation_rate": (api_metrics["actual_rps"] >= int(rate) * MIN_GENERATION_RATIO),
        "error_rate": (api_metrics["error_rate_percent"] is not None and api_metrics["error_rate_percent"] <= MAX_ERROR_PERCENT),
        "api_latency": (api_metrics["p95_ms"] is not None and api_metrics["p95_ms"] <= MAX_API_P95_MS),
        "delivery_rate": (delivery_ratio >= MIN_DELIVERY_RATIO),
        "backlog_growth": (backlog_growth_ratio <= MAX_BACKLOG_GROWTH_RATIO),
        "no_dead_notifications": (int(last["dead"]) == 0),
    }

    result.update(
        {
            "measurement_seconds": elapsed,
            "observed_acceptance_rps": acceptance_rps,
            "delivery_rps": delivery_rps,
            "delivery_ratio": delivery_ratio,
            "backlog_growth": backlog_growth,
            "backlog_growth_ratio": backlog_growth_ratio,
            "checks": checks,
            "sustainable": all(checks.values()),
        }
    )

    return result


def analyse_run(report):
    run_id = report["run_id"]

    samples = read_samples(run_id)
    workload_start = get_workload_start(run_id)

    api = report["api_metrics"]

    stages = []

    for rate, metrics in api["stages"].items():
        stages.append(
            analyse_stage(
                rate,
                metrics,
                samples,
                workload_start,
            )
        )

    sustainable_stages = [stage for stage in stages if stage["sustainable"]]

    highest = max(
        sustainable_stages,
        key=lambda stage: stage["target_rps"],
        default=None,
    )

    return {
        "workers": report["workers"],
        "run_id": run_id,
        "highest_tested_sustainable_rps": (highest["target_rps"] if highest else None),
        "sustainable_delivery_rps": (highest["delivery_rps"] if highest else None),
        "total_requests": api["total_requests"],
        "total_accepted": api["accepted"],
        "error_rate_percent": (api["error_rate_percent"]),
        "dropped_iterations": (api["dropped_iterations"]),
        "api_p50_ms": api["api_p50_ms"],
        "api_p95_ms": api["api_p95_ms"],
        "api_p99_ms": api["api_p99_ms"],
        "e2e_p95_ms": report["end_to_end_latency"].get("p95_latency_ms"),
        "drain_seconds": report["delivery_drain_seconds"],
        "drained": report["drained"],
        "stages": stages,
    }


def save_comparison(suite_id, results):
    json_path = RESULTS_DIR / f"{suite_id}-comparison.json"

    json_path.write_text(json.dumps(results, indent=2))

    csv_path = RESULTS_DIR / f"{suite_id}-comparison.csv"

    rows = [{key: value for key, value in result.items() if key != "stages"} for result in results]

    with csv_path.open("w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0]),
        )

        writer.writeheader()
        writer.writerows(rows)

    print(f"Comparison saved: {json_path}")
    print(f"CSV saved: {csv_path}")


def save_chart(suite_id, results):
    results = sorted(
        results,
        key=lambda result: result["workers"],
    )

    valid = [result for result in results if result["sustainable_delivery_rps"] is not None]

    if not valid:
        print("No sustainable stages identified. Throughput chart not generated.")
        return

    workers = [result["workers"] for result in valid]

    throughput = [result["sustainable_delivery_rps"] for result in valid]

    plt.figure(figsize=(8, 5))

    plt.plot(
        workers,
        throughput,
        marker="o",
        linewidth=2,
    )

    for worker, rate in zip(workers, throughput):
        plt.annotate(
            f"{rate:.1f}",
            (worker, rate),
            xytext=(0, 10),
            textcoords="offset points",
            ha="center",
        )

    plt.xticks([1, 2, 4])
    plt.xlabel("Number of workers")
    plt.ylabel("Observed deliveries per second")

    plt.title("Herald — Highest Tested Sustainable Throughput")

    plt.ylim(bottom=0)
    plt.grid(alpha=0.3)
    plt.tight_layout()

    chart_path = RESULTS_DIR / f"{suite_id}-throughput.png"

    plt.savefig(chart_path, dpi=200)
    plt.close()

    print(f"Chart saved: {chart_path}")


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--suite",
        required=True,
        type=Path,
    )

    args = parser.parse_args()

    suite = read_json(args.suite)

    if suite["profile"] != "full":
        raise SystemExit("Comparison requires a full benchmark suite")

    results = []

    for run in suite["runs"]:
        report = read_json(RESULTS_DIR / run["report"])

        results.append(analyse_run(report))

    if not results:
        raise SystemExit("No benchmark results")

    print(json.dumps(results, indent=2))

    save_comparison(
        suite["suite_id"],
        results,
    )

    save_chart(
        suite["suite_id"],
        results,
    )


if __name__ == "__main__":
    main()
