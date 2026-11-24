"""
evaluate_w3c.py - evaluation harness for the W3C Trace Context experiments.

Every configuration is evaluated on identical trial seeds (paired design),
with the same metrics as evaluate.py (exact-set ESR@1, Wilson CI, fragments,
false incidents, multi-root F1) and exact McNemar tests with Holm correction.

Graph sources for ranking:
  static  - the service catalogue call graph (optionally stale: a fraction of
            the real edges is missing)
  traced  - the call graph derived from parent/child links of sampled spans
  chain   - traced graph + span index, used by the call-chain ranker
"""

import random
from dataclasses import replace
from typing import Dict, List, Optional, Tuple

import trace_rca  # noqa: F401  (registers the "trace_path" ranker)
from evaluate import is_localized, overlaps, wilson
from log_parser import make_parser
from pipeline import Pipeline, PipelineConfig, parse_events
from research_metrics import holm_bonferroni, mcnemar_paired, multi_root_metrics
from simulator_w3c import W3CSimulator, stale_view
from trace_rca import TraceTopology, derive_call_graph, span_index

MethodSpec = Tuple[PipelineConfig, str]  # (config, graph source)

DEFAULT = PipelineConfig()
METHODS_RANKING: Dict[str, MethodSpec] = {
    "v6, static graph": (DEFAULT, "static"),
    "v6, trace-derived graph": (DEFAULT, "traced"),
    "v6, call-chain ranking": (replace(DEFAULT, ranking="trace_path"), "chain"),
    "v6, earliest ranking": (replace(DEFAULT, ranking="earliest"), "static"),
    "v6, inhibition ranking": (replace(DEFAULT, ranking="inhibition"), "static"),
}


def run_cell(topology, methods: Dict[str, MethodSpec], n_trials: int = 100, seed: int = 1,
             trial_kwargs: Optional[dict] = None, stale_missing: float = 0.0,
             reference: Optional[str] = None) -> Dict[str, dict]:
    trial_kwargs = trial_kwargs or {}
    services = sorted(topology)
    agg = {m: {"loc": 0, "frag": 0, "fp": 0, "f1": 0.0, "paired": []} for m in methods}
    for i in range(n_trials):
        tseed = seed * 100003 + i
        sim = W3CSimulator(tseed, topology)
        events, faults, spans, meta = sim.trial(**trial_kwargs)
        parse_events(events, make_parser())
        graphs = {
            "static": stale_view(topology, stale_missing, random.Random(tseed + 7)),
        }
        traced = derive_call_graph(spans, services)
        graphs["traced"] = traced
        graphs["chain"] = TraceTopology(traced, span_index(spans))
        for name, (cfg, src) in methods.items():
            incs = Pipeline(graphs[src], cfg).run(events, services, meta["t_start"], meta["t_end"])
            rel = [x for x in incs if any(overlaps(x, f) for f in faults)]
            ok = bool(is_localized(incs, faults)) if faults else False
            a = agg[name]
            a["loc"] += ok
            a["paired"].append(ok)
            a["frag"] += len(rel)
            a["fp"] += len(incs) - len(rel)
            if faults:
                a["f1"] += multi_root_metrics(incs, faults, overlaps)["f1"]
    out = {}
    for name, a in agg.items():
        lo, hi = wilson(a["loc"], n_trials)
        out[name] = {"loc": a["loc"] / n_trials, "ci": (lo, hi), "frag": a["frag"] / n_trials,
                     "fp": a["fp"] / n_trials, "f1": a["f1"] / n_trials, "n": n_trials,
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
