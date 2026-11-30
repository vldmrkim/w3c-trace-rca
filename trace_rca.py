"""
trace_rca.py - call-chain evidence from W3C Trace Context for root-cause ranking.

  * derive_call_graph(spans)  - observed service call graph: an edge u -> v for
    every exported span of service v whose parent span belongs to service u.
    Edges whose context is dropped, or that are never sampled, are not observed.
    Experiments pass only pre_fault_spans(...) so the graph is learnt from
    normal traffic before the incident, never from the failing requests.
  * TraceTopology             - a call graph (dict caller -> callees) that also
    carries the span parent index, so that it can be passed to Pipeline.
  * rank_trace_path           - per-trace call-chain ranking: inside an incident,
    an anomalous error span is a "chain leaf" if no other anomalous error span
    of the same trace is its child. Each trace votes for the services of its
    chain leaves; services are ranked by votes, ties and services without
    sampled evidence fall back to Failure-Sink ranking on the carried graph.
"""

from collections import Counter
from typing import Dict, Iterable, List, Optional, Tuple

from rca import RANKERS, rank_topology

Topology = Dict[str, List[str]]


class TraceTopology(dict):
    """dict caller -> callees with an attached span index {span_id: (parent_span_id, service)}."""

    def __init__(self, graph: Topology, span_index: Optional[Dict[str, tuple]] = None):
        super().__init__({k: list(v) for k, v in graph.items()})
        self.span_index = span_index or {}


def span_index(spans: Iterable[dict]) -> Dict[str, tuple]:
    return {s["span_id"]: (s["parent_span_id"], s["service"]) for s in spans}


def pre_fault_spans(spans: Iterable[dict], faults: List[dict]) -> List[dict]:
    """Spans that started before the earliest fault, i.e. what is observable before the incident.

    The call graph used for ranking must not be built from the failing
    requests themselves: their spans trace the exact path to the root cause
    and would leak the answer into the graph. (The RCAEval track applies the
    same rule with the injection time.)
    """
    spans = list(spans)
    if not faults:
        return spans
    t_cut = min(f["start"] for f in faults)
    return [s for s in spans if s["ts"] < t_cut]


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


def _has_cycle(topology: Topology) -> bool:
    state: Dict[str, int] = {}  # 0/absent = unvisited, 1 = visiting, 2 = done

    def dfs(start: str) -> bool:
        stack: List[Tuple[str, int]] = [(start, 0)]
        state[start] = 1
        while stack:
            node, idx = stack[-1]
            nbrs = topology.get(node, ())
            if idx < len(nbrs):
                stack[-1] = (node, idx + 1)
                nxt = nbrs[idx]
                st = state.get(nxt, 0)
                if st == 1:
                    return True
                if st == 0:
                    state[nxt] = 1
                    stack.append((nxt, 0))
            else:
                state[node] = 2
                stack.pop()
        return False

    for s in topology:
        if state.get(s, 0) == 0 and dfs(s):
            return True
    return False


def longest_call_chain(topology: Topology) -> int:
    """Number of services on the longest simple call path (bound for one request's chain)."""
    if not topology:
        return 0
    if not _has_cycle(topology):
        dag_memo: Dict[str, int] = {}

        def dag_depth(node: str) -> int:
            if node in dag_memo:
                return dag_memo[node]
            best = 1 + max((dag_depth(c) for c in topology.get(node, [])), default=0)
            dag_memo[node] = best
            return best

        return max((dag_depth(s) for s in topology), default=0)

    cyc_memo: Dict[Tuple[str, frozenset], int] = {}

    def depth(node: str, on_path: frozenset) -> int:
        key = (node, on_path)
        if key in cyc_memo:
            return cyc_memo[key]
        nxt_path = on_path | {node}
        best = 1 + max((depth(c, nxt_path) for c in topology.get(node, []) if c not in on_path), default=0)
        cyc_memo[key] = best
        return best

    return max((depth(s, frozenset()) for s in topology), default=0)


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
