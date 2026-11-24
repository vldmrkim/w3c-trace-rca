"""
rca.py - Stage 4: rank root-cause candidates inside one incident.

topology: dict caller -> list of callees (the service call graph G).

  * rank_topology   - proposed. Uses the transitive closure of G restricted to
                      the anomalous services S. A service is a "sink" if no
                      other anomalous service is reachable from it outside its
                      own cycle. Sinks rank first, then by first-error time.
  * rank_earliest   - baseline: first error wins.
  * rank_inhibition - Alertmanager-style: a service is muted when one of its
                      DIRECT callees is also alerting (one inhibit rule per
                      dependency); survivors rank first, then by time.
"""

from functools import lru_cache
from typing import Dict, FrozenSet, List, Set, Tuple

Topology = Dict[str, List[str]]


def _first_seen(events: List[dict]) -> Dict[str, float]:
    first: Dict[str, float] = {}
    for e in events:
        s = e["service"]
        if s not in first or e["ts"] < first[s]:
            first[s] = e["ts"]
    return first


def _reachable(topology: Topology, start: str) -> Set[str]:
    seen: Set[str] = set()
    stack = list(topology.get(start, []))
    while stack:
        n = stack.pop()
        if n not in seen:
            seen.add(n)
            stack.extend(topology.get(n, []))
    return seen


@lru_cache(maxsize=256)
def _closure_of_frozen(frozen: Tuple[Tuple[str, Tuple[str, ...]], ...]) -> Dict[str, FrozenSet[str]]:
    topo = {k: list(v) for k, v in frozen}
    return {s: frozenset(_reachable(topo, s)) for s in topo}


def transitive_closure(topology: Topology) -> Dict[str, FrozenSet[str]]:
    """Reachability sets of every caller in G, cached per graph content.

    The graph is frozen into a hashable key, so a mutated graph gets a fresh
    closure. Services that appear only as callees reach nothing (empty set).
    """
    frozen = tuple(sorted((k, tuple(v)) for k, v in topology.items()))
    return _closure_of_frozen(frozen)


def rank_topology(events: List[dict], topology: Topology) -> List[str]:
    first = _first_seen(events)
    anomalous = set(first)
    closure = transitive_closure(topology)
    empty: FrozenSet[str] = frozenset()
    reach = {s: closure.get(s, empty) for s in anomalous}

    def is_sink(a: str) -> bool:
        for b in anomalous:
            if b != a and b in reach[a] and a not in reach[b]:  # b is downstream, not in a cycle with a
                return False
        return True

    return sorted(anomalous, key=lambda s: (0 if is_sink(s) else 1, first[s], s))


def rank_earliest(events: List[dict], topology: Topology = None) -> List[str]:
    first = _first_seen(events)
    return sorted(first, key=lambda s: (first[s], s))


def rank_inhibition(events: List[dict], topology: Topology) -> List[str]:
    first = _first_seen(events)
    firing = set(first)
    muted = {s for s in firing if any(c in firing for c in topology.get(s, []))}
    return sorted(firing, key=lambda s: (1 if s in muted else 0, first[s], s))


RANKERS = {"topology": rank_topology, "earliest": rank_earliest, "inhibition": rank_inhibition}
