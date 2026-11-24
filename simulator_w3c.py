"""
simulator_w3c.py - request-level synthetic workload with W3C Trace Context.

Extends the synthetic testbed of simulator.py (which is left unchanged) with an
explicit request model in which every failing request carries a W3C
`traceparent` from the entry service down the call chain to the faulty service:

  * each request has a 128-bit trace-id; every service hop creates a new 64-bit
    span-id whose parent-id is the caller's span-id;
  * head-based sampling: the `sampled` flag is decided at the start of a trace
    (probability `sampling`) and inherited downstream; only sampled spans are
    exported to the trace backend (parent links are known only for them);
  * context loss: each call edge independently "drops" the traceparent with
    probability `edge_drop_p` for the whole trial (legacy proxy, gateway that
    strips headers, or a message broker without context serialization); the
    callee then starts a new trace (new trace-id, new sampling decision);
  * log/trace correlation: each ERROR log line carries the current trace-id and
    span-id with probability `log_ctx_p` (incomplete logging instrumentation);
  * faults can be injected at any non-entry service (not only at sinks), and
    arbitrary topologies are supported (see random_layered_dag);
  * adversarial clients (E7, off by default): bursts of failing requests to an
    entry service that all carry ONE forged traceparent with sampled=1. The
    entry service applies an ingress policy (tracecontext.inbound_context):
    "trust" keeps the forged trace-id and sampled flag, "resample" keeps the
    trace-id but samples locally, "restart" starts a fresh trace per request.

Normal (non-failing) traffic during the warm-up period produces sampled spans
only; they are used to derive the observed call graph from parent/child links.
"""

import math
import random
from typing import Dict, List, Optional, Tuple

from simulator import TOPOLOGY as BASE_TOPOLOGY, ROOT_MSG, BIN_MS, WARMUP_BINS, TOTAL_BINS
from tracecontext import format_traceparent, inbound_context, new_span_id, new_trace_id

Topology = Dict[str, List[str]]


def _poisson(rng: random.Random, lam: float) -> int:
    if lam > 30:  # normal approximation for speed
        return max(0, int(round(rng.gauss(lam, math.sqrt(lam)))))
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def entries_of(topology: Topology) -> List[str]:
    callees = {c for cs in topology.values() for c in cs}
    return sorted(s for s in topology if s not in callees)


def edges_of(topology: Topology) -> List[Tuple[str, str]]:
    return sorted((u, v) for u, cs in topology.items() for v in cs)


def random_layered_dag(n_services: int, n_layers: int, seed: int, extra_edge_p: float = 0.08) -> Topology:
    """Layered DAG with one entry gateway; every service is reachable from the gateway."""
    rng = random.Random(seed)
    names = ["api-gateway"] + [f"svc-{i:02d}" for i in range(1, n_services)]
    layers: List[List[str]] = [[names[0]]]
    rest = names[1:]
    per = max(1, len(rest) // (n_layers - 1))
    for li in range(n_layers - 1):
        chunk = rest[li * per:(li + 1) * per] if li < n_layers - 2 else rest[li * per:]
        layers.append(chunk)
    topo: Topology = {s: [] for s in names}
    for li in range(1, len(layers)):
        for s in layers[li]:
            parent = rng.choice(layers[li - 1])
            topo[parent].append(s)
            for lj in range(li):
                for cand in layers[lj]:
                    if cand != parent and rng.random() < extra_edge_p:
                        topo[cand].append(s)
    return {k: sorted(set(v)) for k, v in topo.items()}


def stale_view(topology: Topology, missing_frac: float, rng: random.Random) -> Topology:
    """Static call graph that misses a fraction of the real edges (outdated service catalogue)."""
    edges = edges_of(topology)
    k = int(round(missing_frac * len(edges)))
    drop = set(rng.sample(edges, k)) if k else set()
    out: Topology = {s: [] for s in topology}
    for u, v in edges:
        if (u, v) not in drop:
            out[u].append(v)
    return out


def _simple_paths(topology: Topology, src: str, dst: str, limit: int = 200) -> List[List[str]]:
    paths, stack = [], [(src, [src])]
    while stack and len(paths) < limit:
        node, path = stack.pop()
        if node == dst:
            paths.append(path)
            continue
        for c in topology.get(node, []):
            if c not in path:
                stack.append((c, path + [c]))
    return paths


class W3CSimulator:
    def __init__(self, seed: int, topology: Optional[Topology] = None,
                 gateway_rate: float = 4.0, base_rate: float = 0.3):
        self.rng = random.Random(seed)
        self.topology = topology or BASE_TOPOLOGY
        self.services = sorted(self.topology)
        self.entries = entries_of(self.topology)
        self.rate = {s: base_rate for s in self.services}
        for e in self.entries:
            self.rate[e] = gateway_rate

    # ------------------------------------------------------------------ helpers
    def _ctx_fields(self, trace_id: str, span_id: str, sampled: bool, log_ctx_p: float) -> dict:
        if self.rng.random() < log_ctx_p:
            return {"trace_id": trace_id, "span_id": span_id,
                    "traceparent": format_traceparent(trace_id, span_id, sampled)}
        return {"trace_id": "", "span_id": "", "traceparent": ""}

    def background_errors(self, bins: int, log_ctx_p: float) -> List[dict]:
        out = []
        for b in range(bins):
            for s in self.services:
                for _ in range(_poisson(self.rng, self.rate[s])):
                    ev = {"ts": (b + self.rng.random()) * BIN_MS, "service": s, "level": "ERROR",
                          "message": f"Request failed with status {self.rng.choice([400, 404, 429])} "
                                     f"for client {self.rng.randint(1000, 9999)}"}
                    ev.update(self._ctx_fields(new_trace_id(self.rng), new_span_id(self.rng), False, log_ctx_p))
                    out.append(ev)
        return out

    def normal_spans(self, dropped: set, sampling: float, rps: float, seconds: float,
                     fanout_p: float = 0.6) -> List[dict]:
        """Sampled spans of successful requests (used only to observe the call graph)."""
        spans: List[dict] = []
        n_req = _poisson(self.rng, rps * seconds)
        for _ in range(n_req):
            if self.rng.random() >= sampling:
                continue  # unsampled entry trace: nothing exported
            entry = self.rng.choice(self.entries)
            t = self.rng.random() * seconds * 1000.0
            tid = new_trace_id(self.rng)
            stack = [(entry, None, tid, True)]
            while stack:
                svc, parent, trace_id, sampled = stack.pop()
                sid = new_span_id(self.rng)
                if sampled:
                    spans.append({"trace_id": trace_id, "span_id": sid, "parent_span_id": parent,
                                  "service": svc, "ts": t, "error": False})
                for c in self.topology.get(svc, []):
                    if self.rng.random() < fanout_p:
                        if (svc, c) in dropped:  # callee starts a new trace with its own sampling decision
                            stack.append((c, None, new_trace_id(self.rng), self.rng.random() < sampling))
                        else:
                            stack.append((c, sid, trace_id, sampled))
        return spans

    # ------------------------------------------------------------------ cascade
    def cascade(self, root: str, t0: float, dropped: set, *, hop_delay=(20, 100), n_req=(8, 20),
                burst_ms=(100, 300), skew_root_ms: float = 0.0, drop_root: bool = False,
                log_ctx_p: float = 0.8, sampling: float = 1.0, max_paths: int = 6) -> Tuple[List[dict], List[dict]]:
        paths: List[List[str]] = []
        for e in self.entries:
            paths.extend(_simple_paths(self.topology, e, root))
        if len(paths) > max_paths:
            paths = self.rng.sample(paths, max_paths)
        burst = self.rng.uniform(*burst_ms)
        events: List[dict] = []
        spans: List[dict] = []
        code = self.rng.choice([100, 250, 500])
        for path in paths:
            for _ in range(self.rng.randint(*n_req)):
                # forward pass: contexts along the call chain
                ctx = []
                for i, svc in enumerate(path):
                    if i == 0 or (path[i - 1], svc) in dropped:
                        trace_id, sampled, parent = new_trace_id(self.rng), self.rng.random() < sampling, None
                    else:
                        trace_id, sampled, parent = ctx[-1][0], ctx[-1][1], ctx[-1][2]
                    ctx.append((trace_id, sampled, new_span_id(self.rng), parent))
                # backward pass: error times from the faulty service up to the entry
                times = [0.0] * len(path)
                times[-1] = t0 + self.rng.uniform(0, burst)
                for i in range(len(path) - 2, -1, -1):
                    times[i] = times[i + 1] + self.rng.uniform(*hop_delay)
                for i, svc in enumerate(path):
                    trace_id, sampled, span_id, parent = ctx[i]
                    if sampled:
                        spans.append({"trace_id": trace_id, "span_id": span_id, "parent_span_id": parent,
                                      "service": svc, "ts": times[i], "error": True})
                    if svc == root and drop_root:
                        continue
                    if svc == root:
                        msg = ROOT_MSG.get(root, "InternalError: operation failed with code {n}").format(n=code)
                        ts = times[i] + skew_root_ms
                    else:
                        msg = (f"UpstreamTimeoutException: call to {path[i + 1]} timed out after "
                               f"{self.rng.choice([2000, 3000, 5000])}ms")
                        ts = times[i]
                    ev = {"ts": ts, "service": svc, "level": "ERROR", "message": msg}
                    ev.update(self._ctx_fields(trace_id, span_id, sampled, log_ctx_p))
                    events.append(ev)
        return events, spans

    # ------------------------------------------------------------------ attacker
    def attack(self, t_from: float, t_to: float, policy: str, sampling: float, log_ctx_p: float,
               period_ms=(1500.0, 2500.0), burst=(8, 15), burst_ms: float = 200.0) -> Tuple[List[dict], List[dict]]:
        """Bursts of client-error requests replaying one forged traceparent (sampled=1)."""
        entry = self.entries[0]
        forged = format_traceparent(new_trace_id(self.rng), new_span_id(self.rng), sampled=True)
        events: List[dict] = []
        spans: List[dict] = []
        t = t_from + self.rng.uniform(*period_ms)
        while t < t_to:
            for _ in range(self.rng.randint(*burst)):
                ts = t + self.rng.random() * burst_ms
                ctx, continued = inbound_context(forged, trusted=False, policy=policy,
                                                 sampler=lambda: self.rng.random() < sampling, rng=self.rng)
                span_id = new_span_id(self.rng)
                if ctx.sampled:
                    spans.append({"trace_id": ctx.trace_id, "span_id": span_id,
                                  "parent_span_id": ctx.span_id if continued else None,
                                  "service": entry, "ts": ts, "error": False, "attack": True})
                ev = {"ts": ts, "service": entry, "level": "ERROR",
                      "message": f"Request failed with status 400 for client {self.rng.randint(1000, 9999)}"}
                ev.update(self._ctx_fields(ctx.trace_id, span_id, ctx.sampled, log_ctx_p))
                events.append(ev)
            t += self.rng.uniform(*period_ms)
        return events, spans

    # -------------------------------------------------------------------- trial
    def trial(self, *, root_pool: str = "sinks", n_roots: int = 1, skew_range: Tuple[float, float] = (0.0, 0.0),
              hop_delay=(20, 100), log_ctx_p: float = 0.8, edge_drop_p: float = 0.0, sampling: float = 1.0,
              normal_rps: float = 25.0, drop_root: bool = False, concurrent_gap_ms=(0.0, 150.0),
              attack: bool = False, ingress_policy: str = "trust"):
        topo = self.topology
        if root_pool == "sinks":
            pool = [s for s in self.services if not topo[s]]
        elif root_pool == "intermediate":
            pool = [s for s in self.services if topo[s] and s not in self.entries]
        else:  # "non_entry"
            pool = [s for s in self.services if s not in self.entries]
        dropped = {e for e in edges_of(topo) if self.rng.random() < edge_drop_p}
        events = self.background_errors(TOTAL_BINS, log_ctx_p)
        spans = self.normal_spans(dropped, sampling, normal_rps, WARMUP_BINS)
        faults = []
        t_fault = (WARMUP_BINS + 10 + self.rng.random() * 50) * BIN_MS
        roots = self.rng.sample(pool, n_roots)
        for j, root in enumerate(roots):
            t0 = t_fault + (self.rng.uniform(*concurrent_gap_ms) if j else 0.0)
            skew = self.rng.uniform(*skew_range) if skew_range[1] > 0 else 0.0
            ev, sp = self.cascade(root, t0, dropped, hop_delay=hop_delay, skew_root_ms=skew, drop_root=drop_root,
                                  log_ctx_p=log_ctx_p, sampling=sampling)
            events.extend(ev)
            spans.extend(sp)
            faults.append({"root": root, "start": min(e["ts"] for e in ev), "end": max(e["ts"] for e in ev)})
        if attack:  # after all baseline draws: trials without an attack are unchanged
            ev, sp = self.attack(WARMUP_BINS * BIN_MS, TOTAL_BINS * BIN_MS, ingress_policy, sampling, log_ctx_p)
            events.extend(ev)
            spans.extend(sp)
        events.sort(key=lambda e: e["ts"])
        meta = {"t_start": 0.0, "t_end": (TOTAL_BINS - 1) * BIN_MS, "dropped_edges": sorted(dropped)}
        return events, faults, spans, meta
