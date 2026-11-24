"""
evaluate_w3c.py - evaluation harness for the W3C Trace Context experiments.

Every configuration is evaluated on identical trial seeds (paired design),
with the same metrics as evaluate.py (exact-set ESR@1, Wilson CI, fragments,
false incidents, multi-root F1) and exact McNemar tests with Holm correction.

Graph sources for ranking:
  static  - the service catalogue call graph (optionally stale: a fraction of
            the real edges is missing)
  traced  - the call graph derived from parent/child links of sampled spans
            observed BEFORE the fault (normal traffic only; see pre_fault_spans)
  chain   - traced graph + span index of all spans (incl. failing requests,
            which a trace backend holds at incident time), used by the
            call-chain ranker
"""

import random
from dataclasses import replace
from typing import Dict, Optional, Tuple

import trace_rca  # noqa: F401  (registers the "trace_path" ranker)
from evaluate import is_localized, overlaps, wilson
from log_parser import make_parser
from pipeline import Pipeline, PipelineConfig, parse_events
from research_metrics import holm_bonferroni, mcnemar_paired, multi_root_metrics
from simulator_w3c import W3CSimulator, stale_view
from trace_rca import TraceTopology, derive_call_graph, pre_fault_spans, span_index

MethodSpec = Tuple[PipelineConfig, str]  # (config, graph source)

DEFAULT = PipelineConfig()
METHODS_RANKING: Dict[str, MethodSpec] = {
    "v6, static graph": (DEFAULT, "static"),
    "v6, trace-derived graph": (DEFAULT, "traced"),
    "v6, call-chain ranking": (replace(DEFAULT, ranking="trace_path"), "chain"),
    "v6, earliest ranking": (replace(DEFAULT, ranking="earliest"), "static"),
    "v6, inhibition ranking": (replace(DEFAULT, ranking="inhibition"), "static"),
}


_EXECUTOR = None  # optional concurrent.futures executor shared by all cells (see set_executor)


def set_executor(executor) -> None:
    """Run trials of every cell on `executor` (e.g. a ProcessPoolExecutor); None = sequential.

    Trials are independent and seeded, and results are aggregated in trial
    order, so the output is identical with and without an executor.
    """
    global _EXECUTOR
    _EXECUTOR = executor


def map_trials(fn, jobs):
    if _EXECUTOR is None:
        return list(map(fn, jobs))
    return list(_EXECUTOR.map(fn, jobs, chunksize=max(1, len(jobs) // 32)))


def _cell_trial(job) -> Dict[str, Tuple[bool, int, int, float, float, float]]:
    """One paired trial: every method on identical data.

    Returns {method: (localized, frag, fp, f1, rel_dur_s, max_dur_s)}: the mean duration of the
    incidents overlapping a fault and the longest incident of the trial, in seconds. Durations
    expose over-merging (e.g. a replayed trace-id chaining a whole trial into one incident),
    which ESR@1 and false-incident counts alone do not show.
    """
    topology, methods, tseed, trial_kwargs, stale_missing = job
    services = sorted(topology)
    sim = W3CSimulator(tseed, topology)
    events, faults, spans, meta = sim.trial(**trial_kwargs)
    parse_events(events, make_parser())
    graphs = {"static": stale_view(topology, stale_missing, random.Random(tseed + 7))}
    traced = derive_call_graph(pre_fault_spans(spans, faults), services)  # no leakage from fault spans
    graphs["traced"] = traced
    graphs["chain"] = TraceTopology(traced, span_index(spans))
    res = {}
    for name, (cfg, src) in methods.items():
        incs = Pipeline(graphs[src], cfg).run(events, services, meta["t_start"], meta["t_end"])
        rel = [x for x in incs if any(overlaps(x, f) for f in faults)]
        ok = bool(is_localized(incs, faults)) if faults else False
        f1 = multi_root_metrics(incs, faults, overlaps)["f1"] if faults else 0.0
        rel_dur = sum(x.end - x.start for x in rel) / len(rel) / 1000.0 if rel else 0.0
        max_dur = max((x.end - x.start for x in incs), default=0.0) / 1000.0
        res[name] = (ok, len(rel), len(incs) - len(rel), f1, rel_dur, max_dur)
    return res


def run_cell(topology, methods: Dict[str, MethodSpec], n_trials: int = 100, seed: int = 1,
             trial_kwargs: Optional[dict] = None, stale_missing: float = 0.0,
             reference: Optional[str] = None) -> Dict[str, dict]:
    trial_kwargs = trial_kwargs or {}
    agg = {m: {"loc": 0, "frag": 0, "fp": 0, "f1": 0.0, "rel_dur": 0.0, "max_dur": 0.0, "paired": []}
           for m in methods}
    jobs = [(topology, methods, seed * 100003 + i, trial_kwargs, stale_missing) for i in range(n_trials)]
    for res in map_trials(_cell_trial, jobs):
        for name, (ok, frag, fp, f1, rel_dur, max_dur) in res.items():
            a = agg[name]
            a["loc"] += ok
            a["paired"].append(ok)
            a["frag"] += frag
            a["fp"] += fp
            a["f1"] += f1
            a["rel_dur"] += rel_dur
            a["max_dur"] += max_dur
    out = {}
    for name, a in agg.items():
        lo, hi = wilson(a["loc"], n_trials)
        out[name] = {"loc": a["loc"] / n_trials, "ci": (lo, hi), "frag": a["frag"] / n_trials,
                     "fp": a["fp"] / n_trials, "f1": a["f1"] / n_trials, "n": n_trials,
                     "rel_inc_dur_s": a["rel_dur"] / n_trials, "max_inc_dur_s": a["max_dur"] / n_trials,
                     "paired": a["paired"]}
    if reference:
        tests, pv = {}, {}
        for name in methods:
            if name == reference:
                continue
            tests[name] = mcnemar_paired(out[reference]["paired"], out[name]["paired"])
            pv[name] = tests[name]["p"]
        adj = holm_bonferroni(pv) if pv else {}
        for name in tests:
            tests[name]["p_holm"] = adj[name]
            out[name]["test_vs_ref"] = tests[name]
    return out
