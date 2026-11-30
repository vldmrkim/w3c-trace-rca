"""
experiments_w3c.py - W3C Trace Context and sensitivity experiments.

  python experiments_w3c.py --trials 100 --seed 1 --out results_new/w3c_results.json

E1  trace-context coverage and propagation loss (slow cascades): DSU merging
    under incomplete log correlation (log_ctx_p) and dropped traceparent edges.
E2  stale service catalogue vs. trace-derived call graph (clock skew, faults at
    any non-entry service; 9-service and 40-service topologies).
E3  head-based sampling rate vs. trace-derived ranking.
E4  fault location (sink / intermediate) on both topologies.
E5  one-at-a-time sensitivity of the original synthetic pipeline
    (gap window, trace window, MAD k, clock-skew magnitude, hop delay).
E6  multi-root metrics for all original methods (concurrent scenario).
E7  adversarial clients replaying one forged traceparent (sampled=1): effect on
    trace-id merging and on the tracing backend; ingress policies
    (trust / resample / restart) and the max_groups_per_trace guard.
E8  topology robustness: E2/E3 key cells on 10 random 40-service DAGs.
All cells use identical trial seeds (seed * 100003 + i) and 100 trials.
"""

import argparse
import json
import os
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace

from evaluate import METHODS, is_localized, overlaps, wilson
from evaluate_w3c import METHODS_RANKING, map_trials, run_cell, set_executor
from log_parser import make_parser
from pipeline import Pipeline, PipelineConfig, parse_events
from research_metrics import multi_root_metrics
from simulator import BIN_MS, SERVICES, SINKS, TOPOLOGY, TOTAL_BINS, WARMUP_BINS, Simulator
from simulator_w3c import W3CSimulator, edges_of, random_layered_dag
from trace_rca import longest_call_chain

DAG40 = random_layered_dag(40, 6, seed=11)


def strip(out):
    return {k: {kk: vv for kk, vv in v.items() if kk != "paired"} for k, v in out.items()}


# --------------------------------------------------------------------- E1
def e1(n, seed):
    methods = {"v6 (DSU on)": (PipelineConfig(), "static"),
               "v6 -trace (DSU off)": (PipelineConfig(use_trace=False), "static")}
    res = []
    for drop in (0.0, 0.25, 0.5):
        for cov in (1.0, 0.8, 0.5, 0.2, 0.0):
            out = run_cell(TOPOLOGY, methods, n, seed,
                           dict(hop_delay=(900, 1500), log_ctx_p=cov, edge_drop_p=drop),
                           reference="v6 (DSU on)")
            res.append({"edge_drop_p": drop, "log_ctx_p": cov, "methods": strip(out)})
    # sampling does not affect log correlation: same cell at low sampling
    out = run_cell(TOPOLOGY, methods, n, seed,
                   dict(hop_delay=(900, 1500), log_ctx_p=0.8, sampling=0.01), reference="v6 (DSU on)")
    res.append({"edge_drop_p": 0.0, "log_ctx_p": 0.8, "sampling": 0.01, "methods": strip(out)})
    return res


# --------------------------------------------------------------------- E2/E3/E4
RANK_METHODS = {k: v for k, v in METHODS_RANKING.items() if k != "v6, inhibition ranking"}


def e2(n, seed):
    res = []
    for tname, topo in (("9-service", TOPOLOGY), ("40-service", DAG40)):
        for miss in (0.0, 0.1, 0.3, 0.5):
            out = run_cell(topo, RANK_METHODS, n, seed,
                           dict(root_pool="non_entry", skew_range=(80, 250)), stale_missing=miss,
                           reference="v6, static graph")
            res.append({"topology": tname, "stale_missing": miss, "methods": strip(out)})
    return res


def e3(n, seed):
    res = []
    for tname, topo in (("9-service", TOPOLOGY), ("40-service", DAG40)):
        for s in (1.0, 0.1, 0.01, 0.001):
            out = run_cell(topo, RANK_METHODS, n, seed,
                           dict(root_pool="non_entry", skew_range=(80, 250), sampling=s), stale_missing=0.3,
                           reference="v6, trace-derived graph")
            res.append({"topology": tname, "sampling": s, "stale_missing": 0.3, "methods": strip(out)})
    return res


def e4(n, seed):
    res = []
    for tname, topo in (("9-service", TOPOLOGY), ("40-service", DAG40)):
        for pool in ("sinks", "intermediate"):
            out = run_cell(topo, RANK_METHODS, n, seed, dict(root_pool=pool), reference="v6, static graph")
            res.append({"topology": tname, "root_pool": pool, "methods": strip(out)})
    return res


# --------------------------------------------------------------------- E5 (original simulator)
def orig_trial(sim: Simulator, kind: str, skew=(0.0, 0.0), hop=(20, 100), drift=None):
    events = sim.background_errors(0.0, TOTAL_BINS, drift_to=drift)
    faults = []
    t_fault = (WARMUP_BINS + 10 + sim.rng.random() * 50) * BIN_MS
    if kind != "no_fault":
        root = sim.rng.choice(SINKS)  # same RNG call order as Simulator.trial
        sk = sim.rng.uniform(*skew) if skew[1] > 0 else 0.0
        ev = sim.cascade(root, t_fault, hop_delay=hop, skew_root_ms=sk)
        events.extend(ev)
        root = next(e["service"] for e in ev if not e["message"].startswith("Upstream"))
        faults.append({"root": root, "start": min(e["ts"] for e in ev), "end": max(e["ts"] for e in ev)})
    events.sort(key=lambda e: e["ts"])
    return events, faults


def _orig_trial(job):
    methods, tseed, kw = job
    sim = Simulator(tseed)
    events, faults = orig_trial(sim, **kw)
    parse_events(events, make_parser())
    res = {}
    for name, cfg in methods.items():
        incs = Pipeline(TOPOLOGY, cfg).run(events, SERVICES, 0.0, (TOTAL_BINS - 1) * BIN_MS)
        rel = [x for x in incs if any(overlaps(x, f) for f in faults)]
        loc = bool(is_localized(incs, faults)) if faults else 0
        res[name] = (loc, len(incs) - len(rel), len(rel))
    return res


def orig_cell(methods, n, seed, **kw):
    agg = {m: [0, 0, 0] for m in methods}  # loc, fp, frag
    for res in map_trials(_orig_trial, [(methods, seed * 100003 + i, kw) for i in range(n)]):
        for name, (loc, fp, frag) in res.items():
            agg[name][0] += loc
            agg[name][1] += fp
            agg[name][2] += frag
    return {m: {"loc": a[0] / n, "ci": wilson(a[0], n), "fp": a[1] / n, "frag": a[2] / n} for m, a in agg.items()}


def e5(n, seed):
    P = PipelineConfig()
    S = METHODS["alertmanager_like"]
    res = {}
    res["delta_ms"] = [{"value": d, "clean": orig_cell({"v6": replace(P, delta_ms=d)}, n, seed, kind="cascade"),
                        "slow": orig_cell({"v6": replace(P, delta_ms=d)}, n, seed, kind="cascade", hop=(900, 1500))}
                       for d in (250.0, 500.0, 1000.0)]
    res["trace_gap_ms"] = [{"value": g, "slow": orig_cell({"v6": replace(P, trace_gap_ms=g)}, n, seed,
                                                           kind="cascade", hop=(900, 1500))}
                           for g in (1000.0, 1500.0, 3000.0, 6000.0)]
    res["k"] = [{"value": k,
                 "clean": orig_cell({"v6": replace(P, k=k), "v5": PipelineConfig(detector="mad", k=k)}, n, seed,
                                    kind="cascade"),
                 "drift": orig_cell({"v6": replace(P, k=k), "v5": PipelineConfig(detector="mad", k=k)}, n, seed,
                                    kind="no_fault", drift=16.0)}
                for k in (2.0, 3.0, 4.0, 5.0)]
    res["skew_ms"] = [{"value": list(sk),
                       "clean": orig_cell({"v6": P, "v6 -topology": replace(P, ranking="earliest"),
                                           "alertmanager_like": S}, n, seed, kind="cascade", skew=sk)}
                      for sk in ((0.0, 0.0), (80.0, 250.0), (250.0, 500.0), (500.0, 1000.0), (1000.0, 2000.0))]
    res["hop_ms"] = [{"value": list(h),
                      "cascade": orig_cell({"v6": P, "v6 -trace": replace(P, use_trace=False),
                                            "alertmanager_like": S}, n, seed, kind="cascade", hop=h)}
                     for h in ((20.0, 100.0), (900.0, 1500.0), (1500.0, 2500.0), (2500.0, 3500.0), (3000.0, 4500.0))]
    return res


# --------------------------------------------------------------------- E6
def _e6_trial(tseed):
    sim = Simulator(tseed)
    events, faults, meta = sim.trial("concurrent")
    parse_events(events, make_parser())
    return {name: multi_root_metrics(Pipeline(TOPOLOGY, cfg).run(events, SERVICES, meta["t_start"], meta["t_end"]),
                                     faults, overlaps)
            for name, cfg in METHODS.items()}


def e6(n, seed):
    agg = {m: {"precision": 0.0, "recall": 0.0, "f1": 0.0, "top2_recall": 0.0, "top3_recall": 0.0} for m in METHODS}
    for res in map_trials(_e6_trial, [seed * 100003 + i for i in range(n)]):
        for name, mm in res.items():
            for k in agg[name]:
                agg[name][k] += mm[k] / n
    return agg


# --------------------------------------------------------------------- E7
def _attack_spans(job):
    topology, tseed, kw = job
    _, _, spans, _ = W3CSimulator(tseed, topology).trial(**kw)
    return sum(1 for sp in spans if sp.get("attack")), len(spans)


def e7(n, seed):
    res = []
    for tname, topo in (("9-service", TOPOLOGY), ("40-service", DAG40)):
        depth = longest_call_chain(topo)
        methods = {"v6 (DSU on)": (PipelineConfig(), "static"),
                   "v6 + trace guard": (PipelineConfig(max_groups_per_trace=depth), "static"),
                   "v6 -trace (DSU off)": (PipelineConfig(use_trace=False), "static")}
        for attack, policy in ((False, "trust"), (True, "trust"), (True, "resample"), (True, "restart")):
            kw = dict(hop_delay=(900, 1500), log_ctx_p=0.8, attack=attack, ingress_policy=policy)
            out = run_cell(topo, methods, n, seed, kw, reference="v6 (DSU on)")
            res.append({"topology": tname, "max_groups_per_trace": depth, "attack": attack,
                        "ingress_policy": policy if attack else None, "methods": strip(out)})
    # tracing-backend load: attacker spans exported at 1 % sampling
    load = []
    for policy in ("trust", "resample", "restart"):
        kw = dict(sampling=0.01, attack=True, ingress_policy=policy)
        counts = map_trials(_attack_spans, [(TOPOLOGY, seed * 100003 + i, kw) for i in range(n)])
        load.append({"ingress_policy": policy, "sampling": 0.01,
                     "attack_spans_per_trial": sum(c[0] for c in counts) / n,
                     "all_spans_per_trial": sum(c[1] for c in counts) / n})
    return {"cells": res, "backend_load": load}


# --------------------------------------------------------------------- E8
def e8(n, seed, topo_seeds=range(11, 21)):
    res = []
    for ts in topo_seeds:
        topo = random_layered_dag(40, 6, seed=ts)
        stale = run_cell(topo, RANK_METHODS, n, seed, dict(root_pool="non_entry", skew_range=(80, 250)),
                         stale_missing=0.3, reference="v6, static graph")
        sampled = run_cell(topo, RANK_METHODS, n, seed,
                           dict(root_pool="non_entry", skew_range=(80, 250), sampling=0.01),
                           stale_missing=0.3, reference="v6, trace-derived graph")
        res.append({"topology_seed": ts, "edges": len(edges_of(topo)),
                    "sinks": sum(1 for v in topo.values() if not v),
                    "stale_0.3": strip(stale), "stale_0.3_sampling_0.01": strip(sampled)})
    summary = {}
    for cell in ("stale_0.3", "stale_0.3_sampling_0.01"):
        summary[cell] = {}
        for m in RANK_METHODS:
            vals = [r[cell][m]["loc"] for r in res]
            summary[cell][m] = {"mean": sum(vals) / len(vals), "min": min(vals), "max": max(vals)}
    return {"per_topology": res, "summary": summary}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=100)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", default="results_new/w3c_results.json")
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 1,
                    help="parallel worker processes (1 = sequential); results are identical either way")
    a = ap.parse_args()
    # Fail before the multi-minute run, not after it, if the output path is unusable.
    if os.path.isdir(a.out):
        ap.error(f"--out must be a file path, not a directory: {a.out}")
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    if a.workers > 1:
        set_executor(ProcessPoolExecutor(max_workers=a.workers))
    t0 = time.time()
    results = {"trials": a.trials, "seed": a.seed,
               "dag40": {"services": len(DAG40), "edges": len(edges_of(DAG40)),
                         "sinks": sum(1 for v in DAG40.values() if not v)}}
    for name, fn in (("E1", e1), ("E2", e2), ("E3", e3), ("E4", e4), ("E5", e5), ("E6", e6),
                     ("E7", e7), ("E8", e8)):
        t = time.time()
        results[name] = fn(a.trials, a.seed)
        print(f"{name} done in {time.time() - t:.0f}s", flush=True)
    results["runtime_s"] = time.time() - t0
    with open(a.out, "w") as f:
        json.dump(results, f, indent=1)
    print("saved", a.out)
