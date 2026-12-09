#!/usr/bin/env python3
"""Build condition-specific statistics and compare reference and netem runs."""
import argparse
from collections import defaultdict
from pathlib import Path
import statistics

from summarize_coursework import plot_metric, samples, write_table


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("network", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    rows = []
    for mode in ("baseline", "delay", "loss", "combined"):
        runs = args.network / mode / mode
        manifests = list(runs.glob("*/manifest.json"))
        summaries = list(runs.glob("*/summary.json"))
        if len(manifests) != 5 or len(summaries) != 5:
            parser.error(f"{mode}: need five completed independent runs")
        rows.extend((mode, topology, strategy, repeat, metric, value)
                    for topology, strategy, repeat, metric, value in samples([runs]))
    write_table(args.output / "observations.csv",
                ("condition", "bootstrap", "relay_selection", "repeat", "metric", "value"), rows)
    grouped = defaultdict(list)
    for mode, _, strategy, _, metric, value in rows:
        grouped[mode, strategy, metric].append(value)
    write_table(args.output / "statistics.csv",
                ("condition", "relay_selection", "metric", "n", "min", "max",
                 "median", "mean", "stddev_sample", "p95"),
                [(*key, len(data), min(data), max(data), statistics.median(data),
                  statistics.mean(data), statistics.stdev(data) if len(data) >= 2 else "",
                  statistics.quantiles(data, n=20, method="inclusive")[-1] if len(data) >= 20 else "")
                 for key, data in sorted(grouped.items())])
    for metric, label in (
        ("lookup_ms", "Длительность FIND_NODE, мс"),
        ("warm_message_ms", "Доставка по активному пулу, мс"),
        ("delivery_recovery_ms", "От отказа до ACK, мс"),
        ("goodput_512KiB_MiB_s", "Goodput файла 512 КиБ, МиБ/с"),
    ):
        plot_metric(args.output, grouped, metric, label)


if __name__ == "__main__":
    main()
