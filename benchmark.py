"""Repeatable end-to-end benchmark for the current synthetic pipeline.

Usage: python benchmark.py --repeats 30 --warmups 5 --lines 200000
This benchmark reports measurements from the machine on which it is run; it does
not hard-code the figures in the paper.
"""
import argparse
import json
import os
import platform
import statistics
import time
import tracemalloc

from log_parser import make_parser
from pipeline import Pipeline, PipelineConfig, parse_events
from simulator import Simulator, SERVICES, TOPOLOGY, TOTAL_BINS, BIN_MS
from detectors import ERROR_LEVELS


def percentile(values, p):
    ordered = sorted(values)
    if not ordered:
        return 0.0
    pos = (len(ordered) - 1) * p
    lo = int(pos)
    hi = min(lo + 1, len(ordered) - 1)
    return ordered[lo] * (hi - pos) + ordered[hi] * (pos - lo)


def make_stream(lines, seed):
    sim = Simulator(seed)
    events = sim.background_errors(0.0, TOTAL_BINS)
    events += sim.info_lines(0.0, lines)
    events += sim.cascade("db-cluster", 70_000.0)
    events.sort(key=lambda e: e["ts"])
    return events


def run(lines=200000, warmups=5, repeats=30, seed=7):
    samples = []
    parse_samples = []
    corr_samples = []
    tracemalloc.start()
    for i in range(warmups + repeats):
        events = make_stream(lines, seed)
        parser = make_parser()
        t0 = time.perf_counter()
        parse_events(events, parser)
        t1 = time.perf_counter()
        Pipeline(TOPOLOGY, PipelineConfig()).run(
            events, SERVICES, 0.0, (TOTAL_BINS - 1) * BIN_MS)
        t2 = time.perf_counter()
        if i >= warmups:
            n = len(events)
            parse_samples.append((t1 - t0) / n * 1e6)
            corr_samples.append((t2 - t1) / n * 1e6)
            samples.append((t2 - t0) / n * 1e6)
    current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    result = {
        "events": len(events), "warmups": warmups, "repeats": repeats,
        "python": platform.python_version(), "platform": platform.platform(),
        "cpu_count_logical": os.cpu_count(),
        "parse_us_per_line_mean": statistics.mean(parse_samples),
        "correlation_us_per_line_mean": statistics.mean(corr_samples),
        "total_us_per_line_mean": statistics.mean(samples),
        "total_us_per_line_p50": percentile(samples, .50),
        "total_us_per_line_p95": percentile(samples, .95),
        "total_us_per_line_p99": percentile(samples, .99),
        "throughput_lines_per_second_mean": 1e6 / statistics.mean(samples),
        "tracemalloc_current_mb": current / 1024**2,
        "tracemalloc_peak_mb": peak / 1024**2,
        "note": "tracemalloc peak includes retained synthetic event dictionaries; run without tracing for production throughput"
    }
    print(json.dumps(result, indent=2))
    return result


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--lines", type=int, default=200000)
    ap.add_argument("--warmups", type=int, default=5)
    ap.add_argument("--repeats", type=int, default=30)
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()
    run(args.lines, args.warmups, args.repeats, args.seed)
