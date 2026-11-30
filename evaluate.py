"""
evaluate.py - benchmark of the proposed v6 pipeline, baselines and ablations.

Methods
  raw_static          one alert per (service, bin) over a calibrated static threshold, no correlation
  earliest_static     static detection + time windows + "first error wins"
  alertmanager_like   static detection + time windows + inhibition by direct callee
  proposed            Template-aware MAD + windows + trace_id merge + topology ranking
  ablation: -template service-level MAD (v5) instead of template-aware MAD
  ablation: -MAD      static detection instead of MAD
  ablation: -trace    no trace_id merge
  ablation: -topology earliest-error ranking instead of topology

Metrics (per scenario, over n trials)
  localized   all true faults are reported by correctly ranked incidents (rule in is_localized)
  fragments   incidents overlapping a fault (1 is ideal)
  false inc.  incidents that overlap no fault (per trial)
  ASR         1 - incidents / raw alerts of the raw_static method on the same data
  MTTD        time to detect, per detected fault: from fault start to the end of the
              detector bin holding the first incident event at or after the fault
              start (an alert cannot fire before its bin closes). Events before the
              fault start (noise merged into the incident) do not count as detection.
              Reported as median and 90th percentile over detected faults, together
              with the detected share. With 1 s bins MTTD is bounded below by the bin
              quantisation (~bin/2 on average); differences between methods show how
              many extra bins a detector needs, not sub-bin speed.
"""

import json
import math
import os
import platform
import time
from pathlib import Path
from typing import Dict, Optional

from detectors import ERROR_LEVELS
from log_parser import make_parser
from pipeline import Pipeline, PipelineConfig, parse_events
from simulator import SCENARIOS, SERVICES, TOPOLOGY, TOTAL_BINS, BIN_MS, Simulator
from research_metrics import multi_root_metrics, mcnemar_paired, bootstrap_mean_ci, holm_bonferroni

MARGIN_MS = 1000.0

METHODS: Dict[str, PipelineConfig] = {
    "raw_static": PipelineConfig(detector="static", grouping=False),
    "earliest_static": PipelineConfig(detector="static", ranking="earliest", use_trace=False),
    "alertmanager_like": PipelineConfig(detector="static", ranking="inhibition", use_trace=False),
    "proposed": PipelineConfig(),
    "  -template": PipelineConfig(detector="mad"),
    "  -MAD": PipelineConfig(detector="static"),
    "  -trace": PipelineConfig(use_trace=False),
    "  -topology": PipelineConfig(ranking="earliest"),
}


def wilson(k: int, n: int, z: float = 1.96):
    if n == 0:
        return 0.0, 0.0
    p = k / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (c - h) / d, (c + h) / d


def overlaps(inc, fault) -> bool:
    return inc.start <= fault["end"] + MARGIN_MS and inc.end >= fault["start"] - MARGIN_MS


def is_localized(incidents, faults) -> bool:
    """One incident: its top-|F| set equals the true roots. As many incidents as
    faults: their top-1 services are exactly the true roots. Otherwise False."""
    roots = {f["root"] for f in faults}
    rel = [i for i in incidents if any(overlaps(i, f) for f in faults)]
    if not rel:
        return False
    if len(rel) == 1:
        return set(rel[0].ranking[: len(faults)]) == roots
    if len(rel) == len(faults):
        return {i.ranking[0] for i in rel} == roots
    return False


def _fault_mttd_ms(incidents, fault, t_start: float, bin_ms: float) -> Optional[float]:
    """Detection latency of one fault, or None if no incident event falls inside it.

    Uses the first incident event with fault start <= ts <= fault end + MARGIN_MS and
    returns the end of its detector bin minus the fault start (always >= 0).
    """
    lo, hi = fault["start"], fault["end"] + MARGIN_MS
    first = None
    for inc in incidents:
        if not overlaps(inc, fault):
            continue
        for ts in inc.event_ts:
            if ts >= lo:
                if ts <= hi and (first is None or ts < first):
                    first = ts
                break
    if first is None:
        return None
    first_bin = int((first - t_start) // bin_ms)
    return t_start + (first_bin + 1) * bin_ms - fault["start"]


def _percentile(values, q: float) -> Optional[float]:
    if not values:
        return None
    v = sorted(values)
    k = (len(v) - 1) * q
    f, c = math.floor(k), math.ceil(k)
    return v[f] + (v[c] - v[f]) * (k - f)


def _json_safe(obj):
    if isinstance(obj, dict):
        return {k: _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_json_safe(v) for v in obj]
    if isinstance(obj, float) and math.isnan(obj):
        return None
    return obj


def run_scenario(scenario: str, n_trials: int, seed: int) -> Dict[str, dict]:
    agg = {m: {"loc": 0, "frag": 0, "fp": 0, "inc": 0,
               "mttd": [], "n_faults": 0,
               "precision": 0.0, "recall": 0.0, "f1": 0.0,
               "top2_recall": 0.0, "top3_recall": 0.0} for m in METHODS}
    raw_total = 0
    paired = {m: [] for m in METHODS}
    trial_f1 = {m: [] for m in METHODS}
    for i in range(n_trials):
        sim = Simulator(seed * 100003 + i)
        events, faults, meta = sim.trial(scenario)
        parse_events(events, make_parser())
        res = {}
        for name, cfg in METHODS.items():
            res[name] = Pipeline(TOPOLOGY, cfg).run(events, SERVICES, meta["t_start"], meta["t_end"])
        raw_total += len(res["raw_static"])
        for name, incs in res.items():
            a = agg[name]
            rel = [x for x in incs if any(overlaps(x, f) for f in faults)]
            localized = bool(is_localized(incs, faults)) if faults else False
            paired[name].append(localized)
            a["inc"] += len(incs)
            a["frag"] += len(rel)
            a["fp"] += len(incs) - len(rel)
            a["loc"] += int(localized)
            if faults:
                bin_ms = METHODS[name].bin_ms
                for f in faults:
                    a["n_faults"] += 1
                    mttd = _fault_mttd_ms(incs, f, meta["t_start"], bin_ms)
                    if mttd is not None:
                        a["mttd"].append(mttd)
                mm = multi_root_metrics(incs, faults, overlaps)
                for key in ("precision", "recall", "f1", "top2_recall", "top3_recall"):
                    a[key] += mm[key]
                trial_f1[name].append(mm["f1"])
    out = {}
    for name, a in agg.items():
        lo, hi = wilson(a["loc"], n_trials)
        out[name] = {"loc": a["loc"] / n_trials, "ci": (lo, hi),
                     "frag": a["frag"] / n_trials, "fp": a["fp"] / n_trials,
                     "asr": 1 - a["inc"] / raw_total if raw_total else float("nan"),
                     "mttd_ms": _percentile(a["mttd"], 0.5),
                     "mttd_p90_ms": _percentile(a["mttd"], 0.9),
                     "detected": (len(a["mttd"]) / a["n_faults"]) if a["n_faults"] else None,
                     "precision": a["precision"] / n_trials,
                     "recall": a["recall"] / n_trials,
                     "f1": a["f1"] / n_trials,
                     "top2_recall": a["top2_recall"] / n_trials,
                     "top3_recall": a["top3_recall"] / n_trials}
    comparisons = {}
    if scenario != "no_fault_drift":
        pvals = {}
        for name in METHODS:
            if name == "proposed":
                continue
            test = mcnemar_paired(paired["proposed"], paired[name])
            comparisons[name] = test
            pvals[name] = test["p"]
        adjusted = holm_bonferroni(pvals)
        for name in comparisons:
            comparisons[name]["p_holm"] = adjusted[name]
    out["_statistics"] = comparisons
    out["_bootstrap_localization_ci"] = bootstrap_mean_ci(
        [float(v) for v in paired["proposed"]], n_boot=10000, seed=seed)
    out["_bootstrap_f1_ci"] = bootstrap_mean_ci(
        trial_f1["proposed"], n_boot=10000, seed=seed + 1) if trial_f1["proposed"] else (0.0, 0.0)
    return out


def print_scenario(scenario: str, out: Dict[str, dict], n_trials: int):
    has_fault = scenario != "no_fault_drift"
    print(f"\n=== {scenario} ({n_trials} trials) ===")
    head = (f"{'method':<20}{'localized %':>12}{'95% CI':>16}{'fragments':>11}"
            f"{'false inc.':>11}{'ASR %':>8}{'det. %':>8}{'MTTD med/p90 ms':>17}")
    print(head if has_fault else f"{'method':<20}{'false incidents/trial':>24}")
    for name, r in out.items():
        if name.startswith("_"):
            continue
        if has_fault:
            ci = f"[{r['ci'][0]*100:.0f}, {r['ci'][1]*100:.0f}]"
            det = f"{r['detected']*100:>8.1f}" if r.get("detected") is not None else f"{'-':>8}"
            if r.get("mttd_ms") is not None:
                mttd_str = f"{r['mttd_ms']:.0f} / {r['mttd_p90_ms']:.0f}".rjust(17)
            else:
                mttd_str = f"{'-':>17}"
            print(f"{name:<20}{r['loc']*100:>12.1f}{ci:>16}{r['frag']:>11.2f}"
                  f"{r['fp']:>11.2f}{r['asr']*100:>8.1f}{det}{mttd_str}")
            if scenario == "concurrent" and name == "proposed":
                print(f"  multi-root proposed: P={r['precision']:.3f}, R={r['recall']:.3f}, "
                      f"F1={r['f1']:.3f}, Top-2 R={r['top2_recall']:.3f}, "
                      f"Top-3 R={r['top3_recall']:.3f}")
        else:
            print(f"{name:<20}{r['fp']:>24.2f}")
    if has_fault and out.get("_statistics"):
        print("  Paired exact McNemar vs proposed (Holm-adjusted):")
        for name, stat in out["_statistics"].items():
            print(f"    {name:<20} n10={stat['n10']:>3} n01={stat['n01']:>3} "
                  f"p={stat['p']:.4g} p_holm={stat['p_holm']:.4g}")
        lo, hi = out["_bootstrap_localization_ci"]
        print(f"  Proposed paired bootstrap localization CI: [{lo*100:.1f}, {hi*100:.1f}]%")
        f1lo, f1hi = out["_bootstrap_f1_ci"]
        print(f"  Proposed multi-root F1 mean={out['proposed']['f1']:.3f}, bootstrap CI=[{f1lo:.3f}, {f1hi:.3f}]")


def throughput(n_lines: int = 200_000, seed: int = 7):
    """Parse every line (INFO + ERROR), then run detection, windows and ranking on the errors."""
    sim = Simulator(seed)
    events = sim.background_errors(0.0, TOTAL_BINS) + sim.info_lines(0.0, n_lines)
    events += sim.cascade("db-cluster", 70_000.0)
    events.sort(key=lambda e: e["ts"])
    parser = make_parser()
    t0 = time.perf_counter()
    parse_events(events, parser)
    t1 = time.perf_counter()
    Pipeline(TOPOLOGY, PipelineConfig()).run(events, SERVICES, 0.0, (TOTAL_BINS - 1) * BIN_MS)
    t2 = time.perf_counter()
    n = len(events)
    print(f"\n=== throughput ({n} log lines, {sum(e['level'] in ERROR_LEVELS for e in events)} errors) ===")
    print(f"  parsing (Drain):            {(t1 - t0) / n * 1e6:7.2f} us/line   {n / (t1 - t0):10.0f} lines/s")
    print(f"  detection+windows+ranking:  {(t2 - t1) / n * 1e6:7.2f} us/line   (batch over the whole stream)")
    print(f"  total:                      {(t2 - t0) / n * 1e6:7.2f} us/line   {n / (t2 - t0):10.0f} lines/s")
    print(f"  environment: python {platform.python_version()}, {platform.system()}, {os.cpu_count()} CPUs, single thread")


def run_all(n_trials: int = 100, seed: int = 1, skip_throughput: bool = False,
            json_out: Optional[str] = None):
    all_scenarios = {}
    for sc in SCENARIOS:
        res = run_scenario(sc, n_trials, seed)
        all_scenarios[sc] = res
        print_scenario(sc, res, n_trials)
    if json_out:
        out_path = Path(json_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "trials": n_trials,
            "seed": seed,
            "scenarios": _json_safe(all_scenarios),
        }
        with out_path.open("w", encoding="utf-8") as f:
            json.dump(payload, f, indent=1)
        print(f"\nsaved {out_path}")
    if not skip_throughput:
        throughput()
