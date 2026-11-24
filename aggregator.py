"""
aggregator.py - Stage 3: group anomalous events into incident candidates.

Two events join the same group if the gap between consecutive anomalous events
is <= delta_ms (gap rule, the same rule as in the paper). Optionally, groups
that share a trace_id (and are not further apart than trace_gap_ms) are merged,
which recovers cascades that are slower than delta_ms when trace_id survives.
"""

from typing import Dict, List


def cluster_events(events: List[dict], delta_ms: float = 500.0,
                   merge_by_trace: bool = False, trace_gap_ms: float = 3000.0) -> List[List[dict]]:
    if not events:
        return []
    ev = sorted(events, key=lambda e: e["ts"])
    groups: List[List[dict]] = [[ev[0]]]
    for e in ev[1:]:
        if e["ts"] - groups[-1][-1]["ts"] <= delta_ms:
            groups[-1].append(e)
        else:
            groups.append([e])

    if merge_by_trace and len(groups) > 1:
        parent = list(range(len(groups)))

        def find(x):
            while parent[x] != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        last_seen: Dict[str, tuple] = {}  # trace_id -> (group index, timestamp)
        for gi, g in enumerate(groups):
            for e in g:
                tid = e.get("trace_id")
                if not tid:
                    continue
                if tid in last_seen and e["ts"] - last_seen[tid][1] <= trace_gap_ms:
                    parent[find(gi)] = find(last_seen[tid][0])
                last_seen[tid] = (gi, e["ts"])
        merged: Dict[int, List[dict]] = {}
        for gi, g in enumerate(groups):
            merged.setdefault(find(gi), []).extend(g)
        groups = [sorted(g, key=lambda e: e["ts"]) for g in merged.values()]
        groups.sort(key=lambda g: g[0]["ts"])
    return groups
