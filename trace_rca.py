"""
trace_rca.py - call-chain evidence from W3C Trace Context for root-cause ranking.

  * derive_call_graph(spans)  - observed service call graph: an edge u -> v for
    every exported span of service v whose parent span belongs to service u.
    Edges whose context is dropped, or that are never sampled, are not observed.
  * TraceTopology             - a call graph (dict caller -> callees) that also
    carries the span parent index, so that it can be passed to Pipeline.
  * rank_trace_path           - per-trace call-chain ranking: inside an incident,
    an anomalous error span is a "chain leaf" if no other anomalous error span
    of the same trace is its child. Each trace votes for the services of its
    chain leaves; services are ranked by votes, ties and services without
    sampled evidence fall back to Failure-Sink ranking on the carried graph.
"""

from collections import Counter
from typing import Dict, Iterable, List, Optional

from rca import RANKERS, rank_topology

Topology = Dict[str, List[str]]


class TraceTopology(dict):
    """dict caller -> callees with an attached span index {span_id: (parent_span_id, service)}."""

    def __init__(self, graph: Topology, span_index: Optional[Dict[str, tuple]] = None):
        super().__init__({k: list(v) for k, v in graph.items()})
        self.span_index = span_index or {}


def span_index(spans: Iterable[dict]) -> Dict[str, tuple]:
    return {s["span_id"]: (s["parent_span_id"], s["service"]) for s in spans}


def derive_call_graph(spans: Iterable[dict], services: Iterable[str]) -> Topology:
    spans = list(spans)
    by_id = {s["span_id"]: s["service"] for s in spans}
    graph: Dict[str, set] = {s: set() for s in services}
    for s in spans:
        p = s["parent_span_id"]
        if p and p in by_id and by_id[p] != s["service"]:
            graph.setdefault(by_id[p], set()).add(s["service"])
            graph.setdefault(s["service"], set())
    return {k: sorted(v) for k, v in graph.items()}


def rank_trace_path(events: List[dict], topology: TraceTopology) -> List[str]:
    fallback = rank_topology(events, topology)
    index = getattr(topology, "span_index", {}) or {}
    err_spans = {e["span_id"]: e for e in events if e.get("span_id") and e["span_id"] in index}
    if not err_spans:
        return fallback
    parents_with_err_child = {index[sid][0] for sid in err_spans if index[sid][0]}
    leaves, total = Counter(), Counter()
    for sid, e in err_spans.items():
        total[e["service"]] += 1
        if sid not in parents_with_err_child:  # deepest anomalous span of its chain
            leaves[e["service"]] += 1
    # share of a service's anomalous spans that terminate their call chain
    ratio = {s: leaves[s] / total[s] for s in total}
    order = {s: i for i, s in enumerate(fallback)}
    return sorted(fallback, key=lambda s: (-round(ratio.get(s, 0.0), 2), order[s]))


RANKERS.setdefault("trace_path", rank_trace_path)
