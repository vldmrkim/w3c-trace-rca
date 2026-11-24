"""
aggregator.py - Stage 3: group anomalous events into incident candidates.

Two events join the same group if the gap between consecutive anomalous events
is <= delta_ms (gap rule, the same rule as in the paper). Optionally, groups
that share a trace_id (and are not further apart than trace_gap_ms) are merged,
which recovers cascades that are slower than delta_ms when trace_id survives.

Trace-id merging trusts the trace_id written into log lines. Two optional
guards limit what a forged or replayed id can do (both off by default, which
keeps the published behaviour):

  * require_valid_trace_id - only W3C trace-ids (32 lowercase hex, not all
    zero) are used for merging; malformed ids are ignored;
  * max_groups_per_trace   - a trace-id that would link more than this many
    gap-groups is not used for merging. A real request follows one bounded
    call chain, whereas an attacker re-sending a fixed traceparent can chain
    unrelated bursts (and the real incident) into one giant incident.
"""

from typing import Dict, List, Optional

from tracecontext import is_valid_trace_id


def cluster_events(events: List[dict], delta_ms: float = 500.0,
                   merge_by_trace: bool = False, trace_gap_ms: float = 3000.0,
                   require_valid_trace_id: bool = False,
                   max_groups_per_trace: Optional[int] = None) -> List[List[dict]]:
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

        blocked = set()
        if max_groups_per_trace is not None:
            spread: Dict[str, set] = {}
            for gi, g in enumerate(groups):
                for e in g:
                    tid = e.get("trace_id")
                    if tid:
                        spread.setdefault(tid, set()).add(gi)
            blocked = {tid for tid, gs in spread.items() if len(gs) > max_groups_per_trace}

        last_seen: Dict[str, tuple] = {}  # trace_id -> (group index, timestamp)
        for gi, g in enumerate(groups):
            for e in g:
                tid = e.get("trace_id")
                if not tid or tid in blocked:
                    continue
                if require_valid_trace_id and not is_valid_trace_id(tid):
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
