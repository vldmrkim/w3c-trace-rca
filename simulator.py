"""
simulator.py - synthetic microservice error streams with ground truth.

Event format: {"ts": ms, "service": str, "level": str, "message": str, "trace_id": str}

Call graph (caller -> callees):
    api-gateway -> orders-service, auth-service, catalog-service
    orders-service -> payment-service, inventory-service
    payment-service -> db-cluster ; auth-service -> db-cluster
    inventory-service -> cache ; catalog-service -> search-index

Scenarios (each returns events + list of true faults):
    clean           one fault, ordered cascade
    clock_skew      root-cause logs are stamped 80-250 ms late
    concurrent      two independent faults 0-150 ms apart
    lost_root_logs  the faulty service writes no logs (limitation case)
    slow_cascade    hop delay 0.9-1.5 s, longer than the window
    no_fault_drift  no fault; the noisy gateway's error rate drifts upward
"""

import math
import random
from typing import Dict, List, Tuple

TOPOLOGY: Dict[str, List[str]] = {
    "api-gateway": ["orders-service", "auth-service", "catalog-service"],
    "orders-service": ["payment-service", "inventory-service"],
    "payment-service": ["db-cluster"],
    "auth-service": ["db-cluster"],
    "inventory-service": ["cache"],
    "catalog-service": ["search-index"],
    "db-cluster": [],
    "cache": [],
    "search-index": [],
}
SERVICES = sorted(TOPOLOGY)
SINKS = [s for s, c in TOPOLOGY.items() if not c]

BIN_MS = 1000.0
WARMUP_BINS = 40
TOTAL_BINS = 120

BASE_RATE = {s: 0.3 for s in SERVICES}   # background errors per second per service
BASE_RATE["api-gateway"] = 4.0           # a "chatty" service (client errors logged as ERROR)

ROOT_MSG = {
    "db-cluster": "ConnectionPoolExhaustedException: max connections {n} reached",
    "cache": "RedisTimeoutException: command GET timed out after {n}ms",
    "search-index": "SearchShardUnavailableException: shard {n} not responding",
}


def _poisson(rng: random.Random, lam: float) -> int:
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


class Simulator:
    def __init__(self, seed: int = 0):
        self.rng = random.Random(seed)

    # ------------------------------------------------------------ background
    def background_errors(self, t0: float, bins: int, drift_to: float = None) -> List[dict]:
        out = []
        for b in range(bins):
            for s in SERVICES:
                lam = BASE_RATE[s]
                if drift_to is not None and s == "api-gateway" and b >= WARMUP_BINS:
                    frac = (b - WARMUP_BINS) / max(1, bins - WARMUP_BINS)
                    lam = BASE_RATE[s] + frac * (drift_to - BASE_RATE[s])
                for _ in range(_poisson(self.rng, lam)):
                    out.append({
                        "ts": t0 + (b + self.rng.random()) * BIN_MS, "service": s, "level": "ERROR",
                        "message": f"Request failed with status {self.rng.choice([400, 404, 429])} for client {self.rng.randint(1000, 9999)}",
                        "trace_id": f"bg{self.rng.getrandbits(40):x}"})
        return out

    def info_lines(self, t0: float, count: int) -> List[dict]:
        span = TOTAL_BINS * BIN_MS
        return [{"ts": t0 + self.rng.random() * span, "service": self.rng.choice(SERVICES), "level": "INFO",
                 "message": f"User HTTP GET /api/v1/resource status 200 request_id={self.rng.randint(1000, 99999)}",
                 "trace_id": f"in{self.rng.getrandbits(40):x}"} for _ in range(count)]

    # --------------------------------------------------------------- cascade
    def cascade(self, root: str, t0: float, hop_delay=(20, 100), n_err=(8, 20), burst_ms=(100, 300),
                skew_root_ms: float = 0.0, drop_root: bool = False, trace_p: float = 0.8) -> List[dict]:
        callers: Dict[str, List[str]] = {}
        for caller, callees in TOPOLOGY.items():
            for c in callees:
                callers.setdefault(c, []).append(caller)

        start = {root: t0}
        via = {root: None}
        queue = [root]
        while queue:  # earliest propagation time through the DAG
            cur = queue.pop(0)
            for up in callers.get(cur, []):
                t = start[cur] + self.rng.uniform(*hop_delay)
                if up not in start or t < start[up]:
                    start[up], via[up] = t, cur
                    queue.append(up)

        cid = f"c{self.rng.getrandbits(32):x}"
        events = []
        for s, ts0 in start.items():
            if s == root and drop_root:
                continue
            n = self.rng.randint(*n_err)
            burst = self.rng.uniform(*burst_ms)
            for j in range(n):
                ts = ts0 + self.rng.uniform(0, burst) + (skew_root_ms if s == root else 0.0)
                if s == root:
                    msg = ROOT_MSG.get(root, "InternalError: code {n}").format(n=self.rng.choice([100, 250, 500]))
                else:
                    msg = f"UpstreamTimeoutException: call to {via[s]} timed out after {self.rng.choice([2000, 3000, 5000])}ms"
                tid = f"{cid}-{j}" if self.rng.random() < trace_p else f"x{self.rng.getrandbits(40):x}"
                events.append({"ts": ts, "service": s, "level": "ERROR", "message": msg, "trace_id": tid})
        return events

    # --------------------------------------------------------------- trials
    def trial(self, scenario: str) -> Tuple[List[dict], List[dict], dict]:
        """Returns (events, faults, meta). faults: [{'root','start','end'}]"""
        t_start = 0.0
        t_end = (TOTAL_BINS - 1) * BIN_MS
        events = self.background_errors(t_start, TOTAL_BINS, drift_to=16.0 if scenario == "no_fault_drift" else None)
        faults: List[dict] = []
        t_fault = (WARMUP_BINS + 10 + self.rng.random() * 50) * BIN_MS

        def add(root, t0, **kw):
            ev = self.cascade(root, t0, **kw)
            events.extend(ev)
            faults.append({"root": root, "start": min(e["ts"] for e in ev), "end": max(e["ts"] for e in ev)})

        if scenario == "clean":
            add(self.rng.choice(SINKS), t_fault)
        elif scenario == "clock_skew":
            add(self.rng.choice(SINKS), t_fault, skew_root_ms=self.rng.uniform(80, 250))
        elif scenario == "concurrent":
            a, b = self.rng.sample(SINKS, 2)
            add(a, t_fault)
            add(b, t_fault + self.rng.uniform(0, 150))
        elif scenario == "lost_root_logs":
            root = self.rng.choice(SINKS)
            ev = self.cascade(root, t_fault, drop_root=True)
            events.extend(ev)
            faults.append({"root": root, "start": min(e["ts"] for e in ev), "end": max(e["ts"] for e in ev)})
        elif scenario == "slow_cascade":
            add(self.rng.choice(SINKS), t_fault, hop_delay=(900, 1500))
        elif scenario == "no_fault_drift":
            pass
        else:
            raise ValueError(f"unknown scenario {scenario}")
        events.sort(key=lambda e: e["ts"])
        return events, faults, {"t_start": t_start, "t_end": t_end}


SCENARIOS = ["clean", "clock_skew", "concurrent", "slow_cascade", "lost_root_logs", "no_fault_drift"]
