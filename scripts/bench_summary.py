#!/usr/bin/env python3
"""Summarise repeated `go test -bench` output: mean, standard deviation, range and
coefficient of variation per benchmark and metric.

    go test ./internal/store -run '^$' -bench . -benchtime 2s -count 8 | tee bench.txt
    python scripts/bench_summary.py bench.txt

A benchmark repeated -count times gives that many samples; the spread between them
is the only honest indication of how much to trust the mean.
"""
import re
import statistics
import sys
from collections import OrderedDict

METRICS = ["ns/op", "sets/s", "p50-µs", "p99-µs", "max-µs", "B/op", "allocs/op", "compactions", "MiB-live"]
line = re.compile(r"^(Benchmark\S+)\s+(\d+)\s+(.*)$")


def main(path):
    runs = OrderedDict()
    for raw in open(path, encoding="utf8", errors="replace"):
        m = line.match(raw.strip())
        if not m:
            continue
        fields = m.group(3).split()
        d = {fields[i + 1]: float(fields[i]) for i in range(0, len(fields) - 1, 2)}
        runs.setdefault(re.sub(r"-\d+$", "", m.group(1)), []).append(d)

    for name, samples in runs.items():
        print(f"\n{name}   ({len(samples)} runs)")
        print(f"  {'metric':12} {'mean':>12} {'stdev':>11} {'CV%':>6} {'min':>12} {'max':>12}")
        for metric in METRICS:
            xs = [s[metric] for s in samples if metric in s]
            if not xs:
                continue
            mean = statistics.fmean(xs)
            sd = statistics.stdev(xs) if len(xs) > 1 else 0.0
            cv = 100 * sd / mean if mean else 0.0
            print(f"  {metric:12} {mean:12.4g} {sd:11.4g} {cv:6.1f} {min(xs):12.4g} {max(xs):12.4g}")


if __name__ == "__main__":
    main(sys.argv[1])
