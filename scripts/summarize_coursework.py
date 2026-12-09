#!/usr/bin/env python3
"""Derive CSV tables and figures from saved experiment JSONL and manifests."""
import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
from statistics import mean, median, quantiles, stdev


def events(root):
    for manifest in sorted(root.glob("*/manifest.json")):
        run = json.loads(manifest.read_text())
        key = (run["bootstrap"], run["relay_selection"], run["repeat"])
        traffic = manifest.parent / "traffic.json"
        if traffic.exists():
            yield key, {"event": "traffic", **json.loads(traffic.read_text())}
        summary = manifest.parent / "summary.json"
        if summary.exists():
            yield key, {"event": "acceptance", **json.loads(summary.read_text())}
        with (manifest.parent / "events.jsonl").open() as stream:
            for line in stream:
                yield key, json.loads(line)


def samples(roots):
    for root in roots:
        for key, event in events(root):
            response = event.get("response", {})
            kind = event["event"]
            if kind == "acceptance":
                for field in ("converged", "candidate_failure", "find_value_after_holder", "tunnel_recovered"):
                    if field in event:
                        yield (*key, field + "_rate", int(event[field]))
            elif kind == "converged":
                yield (*key, "convergence_ms", event["elapsed_ns"] / 1e6)
            elif kind == "lookup" and event["phase"] == "target_absent" and not response["target_in_table_before"]:
                yield (*key, "lookup_ms", event["duration_ns"] / 1e6)
                yield (*key, "multihop_success", int(response["success"] and response["iterations"] >= 2
                                                      and len(response["responders_hex"] or []) >= 2))
                yield (*key, "lookup_rpc", response["rpcs"])
                yield (*key, "lookup_iterations", response["iterations"])
                yield (*key, "lookup_success", int(response["success"]))
            elif kind in {"build", "send"} and "duration_ns" in response:
                if kind == "build":
                    metric = "tunnel_build_ms"
                elif event["request"]["message"].startswith("cold-"):
                    metric = "first_message_ms"
                elif event["request"]["message"].startswith("warm-"):
                    metric = "warm_message_ms"
                else:
                    continue
                yield (*key, metric, response["duration_ns"] / 1e6)
            elif kind == "traffic":
                for field in ("control_records_bytes", "data_records_bytes", "control_fraction", "ake_bytes",
                              "record_crypto_bytes", "frame_header_bytes", "control_fraction_with_ake"):
                    if field in event:
                        yield (*key, field, event[field])
            elif kind in {"failure_detected", "route_switched"}:
                yield (*key, kind + "_ms", event["duration_ns"] / 1e6)
            elif kind == "recovery" and event["verified"]:
                yield (*key, "delivery_recovery_ms", event["duration_ns"] / 1e6)
            elif kind == "file_verification" and event["verified"]:
                size = event["bytes"]
                yield (*key, f"goodput_{size // 1024}KiB_MiB_s", size * 1e9 / (2**20 * event["duration_ns"]))


def write_table(path, header, rows):
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


def plot_metric(output, grouped, metric, axis_label):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    categories = [(topology, strategy, data) for (topology, strategy, name), data in sorted(grouped.items())
                  if name == metric]
    if not categories:
        return
    fig, ax = plt.subplots(figsize=(8, 4), layout="constrained")
    ax.boxplot([data for _, _, data in categories],
               labels=[f"{topology}\n{strategy}" for topology, strategy, _ in categories])
    ax.set_ylabel(axis_label)
    ax.grid(axis="y", alpha=0.3)
    fig.savefig(output / f"{metric}.svg")
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("runs", type=Path, nargs="+")
    args = parser.parse_args()
    args.output.mkdir(exist_ok=True, parents=True)
    rows = list(samples(args.runs))
    if not rows:
        parser.error("no measurements found")
    grouped = defaultdict(list)
    for topology, strategy, _, metric, value in rows:
        grouped[topology, strategy, metric].append(value)
    write_table(args.output / "observations.csv",
                ("bootstrap", "relay_selection", "repeat", "metric", "value"), rows)
    write_table(args.output / "statistics.csv",
                ("bootstrap", "relay_selection", "metric", "n", "min", "max", "median", "mean", "stddev_sample", "p95"),
                [(*key, len(data), min(data), max(data), median(data), mean(data), stdev(data) if len(data) > 1 else "",
                  quantiles(data, n=20, method="inclusive")[-1] if len(data) >= 20 else "")
                 for key, data in sorted(grouped.items())])
    for metric, unit in (("convergence_ms", "Холодная сходимость, мс"),
                         ("lookup_ms", "Длительность FIND_NODE, мс"),
                         ("warm_message_ms", "Доставка по активному туннелю, мс"),
                         ("goodput_512KiB_MiB_s", "Goodput файла 512 КиБ, МиБ/с")):
        plot_metric(args.output, grouped, metric, unit)


if __name__ == "__main__":
    main()
