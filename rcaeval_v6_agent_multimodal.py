#!/usr/bin/env python3
"""Run a blind multimodal log + client-span RCA adaptation on RCAEval RE2-OB.

This is an experimental external-benchmark adapter, not the original synthetic
v6 pipeline. It reads task metadata and telemetry only; it never reads the
answers file or ground-truth labels. Log Trace-ID merging remains disabled.
Pre-injection spans infer call topology. Pre/post client-side RPC spans provide
callee-attributed latency evidence from operationName, allowing a service with
no application logs (for example ProductCatalogService) to receive evidence
from its callers. RCAEval predictions remain compatible with rcaeval-agent.
"""
from __future__ import annotations
from functools import lru_cache
import argparse
import csv
import json
import math
import re
import statistics
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

# Allow running this script from inside the project folder or from another cwd.
PROJECT_DIR = Path(__file__).resolve().parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

from log_parser import HAVE_DRAIN3, make_parser  # noqa: E402
from safe_io import MAX_TABLE_BYTES, check_size, read_json_limited, safe_join  # noqa: E402
from pipeline import Pipeline, PipelineConfig, parse_events  # noqa: E402
from detectors import TemplateAwareMADDetector  # noqa: E402
from aggregator import cluster_events  # noqa: E402
from rca import _reachable  # noqa: E402

ERROR_RE = re.compile(
    r"\b(error|err|critical|fatal|severe|exception|traceback|panic|crash)\b"
    r"|\b(failed|failure|timeout|timed out|refused|unavailable|connection reset)\b",
    re.IGNORECASE,
)


def read_table_rows(path: Path) -> List[dict]:
    """Read RCAEval telemetry from Parquet (preferred) or CSV (legacy layout)."""
    if not path.exists():
        return []
    check_size(path, MAX_TABLE_BYTES)
    if path.suffix.lower() == ".parquet":
        try:
            import pandas as pd
        except ImportError as exc:
            raise RuntimeError("Reading Parquet requires pandas and pyarrow; run `python -m pip install pandas pyarrow`") from exc
        frame = pd.read_parquet(path)
        # Convert pandas NaN/NA values to empty strings so the existing field
        # normalisation logic can handle both Parquet and legacy CSV uniformly.
        frame = frame.astype(object).where(frame.notna(), "")
        return frame.to_dict(orient="records")
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def _numeric_epoch_ms(value: str) -> Optional[float]:
    """Convert Unix timestamps of s/ms/us/ns magnitude to epoch milliseconds."""
    if value is None:
        return None
    value = str(value).strip()
    if not value:
        return None
    try:
        x = float(value)
    except ValueError:
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp() * 1000.0
        except ValueError:
            return None
    ax = abs(x)
    if ax >= 1e17:       # nanoseconds
        return x / 1e6
    if ax >= 1e14:       # microseconds
        return x / 1e3
    if ax >= 1e11:       # milliseconds
        return x
    return x * 1000.0  # seconds


def _numeric_epoch_seconds(value: str) -> Optional[float]:
    ms = _numeric_epoch_ms(value)
    return None if ms is None else ms / 1000.0

@lru_cache(maxsize=32)
def _service_candidates_index(candidates: tuple):
    candidate_map = {
        str(c).strip().lower(): str(c).strip().lower()
        for c in candidates
    }
    ordered_candidates = tuple(
        sorted(candidate_map, key=len, reverse=True)
    )
    return candidate_map, ordered_candidates


def map_service(raw: str, candidates: Sequence[str]) -> Optional[str]:
    """Map container/service names to the benchmark's closed service vocabulary."""
    if raw is None:
        return None

    s = str(raw).strip().lower()
    if not s:
        return None

    candidate_key = tuple(str(c) for c in candidates)
    candidate_map, ordered_candidates = _service_candidates_index(candidate_key)

    if s in candidate_map:
        return candidate_map[s]

    # Longest-prefix matching.
    for c in ordered_candidates:
        if s.startswith(c) and (len(s) == len(c) or s[len(c)] in "-_./"):
            return c
        if s.endswith("/" + c):
            return c

    # Conservative suffix normalization.
    for suffix in ("-service", "_service", "service"):
        if s.endswith(suffix):
            trimmed = s[:-len(suffix)].rstrip("-_./")
            if trimmed in candidate_map:
                return trimmed

    # Namespace/container path.
    tail = re.split(r"[/\\]", s)[-1]
    if tail in candidate_map:
        return tail

    for suffix in ("-service", "_service", "service"):
        if tail.endswith(suffix):
            trimmed = tail[:-len(suffix)].rstrip("-_./")
            if trimmed in candidate_map:
                return trimmed

    return None



def classify_level(row: dict, mode: str) -> Optional[str]:
    """Return a canonical level; `regex` is an explicit message-based heuristic."""
    columns = {str(k).strip().lower(): k for k in row}
    level_key = columns.get("level") or columns.get("severity")
    error_key = columns.get("error")
    if mode == "all":
        return "ERROR"
    if mode in ("auto", "column") and level_key is not None:
        value = str(row.get(level_key, "")).strip().upper()
        return value or "INFO"
    if mode in ("auto", "column") and error_key is not None:
        value = str(row.get(error_key, "")).strip().lower()
        return "ERROR" if value in {"1", "true", "yes", "y", "error"} else "INFO"
    if mode == "column":
        raise ValueError("--severity-mode column was selected, but logs.csv has no level/severity/error column")
    msg_key = columns.get("message") or columns.get("log") or columns.get("line")
    message = str(row.get(msg_key, "")) if msg_key is not None else ""
    # Keep non-error messages too: Drain3 must mine templates on the full log
    # stream, while the detector itself filters ERROR/CRITICAL/FATAL events.
    return "ERROR" if ERROR_RE.search(message) else "INFO"


def read_log_events(
    logs_path: Path,
    candidates: Sequence[str],
    start_ms: float,
    end_ms: float,
    severity_mode: str,
) -> Tuple[List[dict], dict]:
    rows = read_table_rows(logs_path)
    if not rows:
        return [], {"rows": 0, "in_window": 0, "mapped_services": 0, "total_events": 0,
                    "error_events": 0, "unmapped": 0}

    first = rows[0]
    cols = {str(k).strip().lower(): k for k in first}
    ts_key = cols.get("timestamp") or cols.get("time")
    service_key = cols.get("container_name") or cols.get("container") or cols.get("service") or cols.get("servicename")
    msg_key = cols.get("message") or cols.get("log") or cols.get("line")
    if ts_key is None or service_key is None or msg_key is None:
        raise ValueError(
            f"Unexpected logs.csv columns {list(first)}; need timestamp/time, "
            "container_name/container/service and message/log/line"
        )

    events: List[dict] = []
    in_window = mapped = unmapped = 0
    for row in rows:
        ts = _numeric_epoch_ms(row.get(ts_key))
        if ts is None or not (start_ms <= ts <= end_ms):
            continue
        in_window += 1
        service = map_service(row.get(service_key), candidates)
        if service is None:
            unmapped += 1
            continue
        mapped += 1
        level = classify_level(row, severity_mode)
        event = {"ts": ts, "service": service, "level": level, "message": str(row.get(msg_key, ""))}
        # Keep an ID only when it is actually present in the log row. The normal
        # RCAEval RE2 logs schema does not require or guarantee this field.
        trace_key = cols.get("trace_id") or cols.get("traceid")
        if trace_key and row.get(trace_key):
            event["trace_id"] = str(row[trace_key])
        events.append(event)

    return events, {
        "rows": len(rows), "in_window": in_window, "mapped_services": mapped,
        "total_events": len(events),
        "error_events": sum(e["level"] in {"ERROR", "CRITICAL", "FATAL"} for e in events),
        "unmapped": unmapped,
        "has_level_column": ("level" in cols or "severity" in cols),
        "has_trace_id_column": ("trace_id" in cols or "traceid" in cols),
    }


def infer_topology_from_preinjection_traces(
    traces_path: Path, candidates: Sequence[str], inject_time_s: float
) -> Tuple[Dict[str, List[str]], int, int]:
    """Infer a service call graph from spans strictly before fault injection."""
    rows = read_table_rows(traces_path)
    graph: Dict[str, set] = {str(s).lower(): set() for s in candidates}
    if not rows:
        return {k: [] for k in graph}, 0, 0

    cols = {str(k).strip().lower(): k for k in rows[0]}
    trace_key = cols.get("traceid") or cols.get("trace_id")
    span_key = cols.get("spanid") or cols.get("span_id")
    parent_key = cols.get("parentspanid") or cols.get("parent_span_id")
    service_key = cols.get("servicename") or cols.get("service_name") or cols.get("service")
    # RCAEval RE2-OB has a human-readable `time` column (HH:MM), while
    # `startTime`/`startTimeMillis` contain the Unix epoch timestamp. Prefer
    # the numeric epoch columns; choosing `time` first silently discarded
    # every span and produced an empty call graph.
    time_key = (cols.get("starttimemillis") or cols.get("starttime")
                or cols.get("timestamp") or cols.get("time"))
    if not all((trace_key, span_key, parent_key, service_key, time_key)):
        raise ValueError(f"Unexpected traces.csv columns {list(rows[0])}; cannot reconstruct parent-child calls")

    selected = []
    span_services: Dict[Tuple[str, str], str] = {}
    for row in rows:
        t = _numeric_epoch_seconds(row.get(time_key))
        if t is None or t >= inject_time_s:
            continue
        raw_service = str(row.get(service_key, "")).strip()
        service = map_service(raw_service, candidates)
        if service is None:
            continue
        trace_id = str(row.get(trace_key, "")).strip()
        span_id = str(row.get(span_key, "")).strip()
        if not trace_id or not span_id:
            continue
        selected.append((trace_id, span_id, str(row.get(parent_key, "")).strip(), service))
        span_services[(trace_id, span_id)] = service

    edges = set()
    for trace_id, _span_id, parent_id, child_service in selected:
        if not parent_id:
            continue
        parent_service = span_services.get((trace_id, parent_id))
        if parent_service and parent_service != child_service:
            graph.setdefault(parent_service, set()).add(child_service)
            edges.add((parent_service, child_service))

    # Keep the public return shape stable for callers. Additional trace-name
    # coverage is exposed separately by the optional diagnostics helper below.
    return {k: sorted(v) for k, v in graph.items()}, len(selected), len(edges)



def _percentile(values: Sequence[float], q: float) -> Optional[float]:
    """Linear-interpolated percentile; q is in [0, 1]."""
    if not values:
        return None
    xs = sorted(float(x) for x in values)
    if len(xs) == 1:
        return xs[0]
    pos = (len(xs) - 1) * q
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return xs[lo]
    frac = pos - lo
    return xs[lo] * (1.0 - frac) + xs[hi] * frac


def _target_service_from_operation(operation: str, candidates: Sequence[str]) -> Optional[str]:
    """Extract the downstream RPC target encoded in Online Boutique operationName."""
    if not operation:
        return None
    match = re.search(r"([A-Za-z][A-Za-z0-9]*Service)/", str(operation))
    if not match:
        return None
    return map_service(match.group(1), candidates)


def infer_topology_and_trace_call_evidence(
    traces_path: Path,
    candidates: Sequence[str],
    t_start_s: float,
    inject_time_s: float,
    t_end_s: float,
    min_samples: int = 50,
) -> Tuple[Dict[str, List[str]], int, int, Dict[str, dict]]:
    """Infer pre-fault topology and score anomalous caller-side RPC spans by callee.

    A span emitted by caller service A with operationName naming BService/Method
    is treated as client-side evidence about the A -> B call. Baseline and post
    periods are compared per (caller, target, operation), with support guards.
    The score requires concurrent tail-latency and baseline-exceedance evidence;
    a service is not flagged from traffic volume alone.
    """
    rows = read_table_rows(traces_path)
    graph: Dict[str, set] = {str(s).lower(): set() for s in candidates}
    if not rows:
        return {k: [] for k in graph}, 0, 0, {}

    cols = {str(k).strip().lower(): k for k in rows[0]}
    trace_key = cols.get("traceid") or cols.get("trace_id")
    span_key = cols.get("spanid") or cols.get("span_id")
    parent_key = cols.get("parentspanid") or cols.get("parent_span_id")
    service_key = cols.get("servicename") or cols.get("service_name") or cols.get("service")
    time_key = (cols.get("starttimemillis") or cols.get("starttime")
                or cols.get("timestamp") or cols.get("time"))
    operation_key = cols.get("operationname") or cols.get("operation_name") or cols.get("methodname")
    duration_key = cols.get("duration") or cols.get("duration_ms")
    status_key = cols.get("statuscode") or cols.get("status_code")
    if not all((trace_key, span_key, parent_key, service_key, time_key)):
        raise ValueError(f"Unexpected traces columns {list(rows[0])}; cannot reconstruct call graph")

    span_services: Dict[Tuple[str, str], str] = {}
    selected_pre: List[Tuple[str, str, str, str]] = []
    # key=(caller, target, operation); keep raw samples only within fixed task window.
    groups: Dict[Tuple[str, str, str], dict] = {}
    pre_span_count = 0

    for row in rows:
        ts_s = _numeric_epoch_seconds(row.get(time_key))
        if ts_s is None or ts_s < t_start_s or ts_s > t_end_s:
            continue
        caller = map_service(str(row.get(service_key, "")), candidates)
        if caller is None:
            continue
        trace_id = str(row.get(trace_key, "")).strip()
        span_id = str(row.get(span_key, "")).strip()
        parent_id = str(row.get(parent_key, "")).strip()
        if ts_s < inject_time_s and trace_id and span_id:
            pre_span_count += 1
            selected_pre.append((trace_id, span_id, parent_id, caller))
            span_services[(trace_id, span_id)] = caller

        operation = str(row.get(operation_key, "")).strip() if operation_key else ""
        target = _target_service_from_operation(operation, candidates)
        # Same-service/server spans are not client-call evidence.
        if target is None or target == caller or duration_key is None:
            continue
        try:
            duration = float(row.get(duration_key))
        except (TypeError, ValueError):
            continue
        if not math.isfinite(duration) or duration < 0:
            continue
        key = (caller, target, operation)
        item = groups.setdefault(key, {"pre": [], "post": [], "status_pre": [], "status_post": []})
        status = None
        if status_key is not None:
            try:
                status = int(float(row.get(status_key)))
            except (TypeError, ValueError):
                status = None
        if ts_s < inject_time_s:
            item["pre"].append(duration)
            if status is not None:
                item["status_pre"].append(status)
            # An operation name that points to a candidate downstream service
            # also supplies an observed pre-fault call-graph edge.
            graph.setdefault(caller, set()).add(target)
        else:
            item["post"].append(duration)
            if status is not None:
                item["status_post"].append(status)

    # Add parent-span -> child-span service edges, using only pre-injection spans.
    edges = set()
    for trace_id, _span_id, parent_id, child_service in selected_pre:
        if not parent_id:
            continue
        parent_service = span_services.get((trace_id, parent_id))
        if parent_service and parent_service != child_service:
            graph.setdefault(parent_service, set()).add(child_service)
            edges.add((parent_service, child_service))
    edges.update((caller, target) for (caller, target, _op), g in groups.items()
                 if g["pre"] and caller != target)

    target_calls: Dict[str, List[dict]] = defaultdict(list)
    for (caller, target, operation), item in groups.items():
        pre = item["pre"]
        post = item["post"]
        if len(pre) < min_samples or len(post) < min_samples:
            continue
        pre_p95 = _percentile(pre, 0.95)
        pre_p99 = _percentile(pre, 0.99)
        post_p95 = _percentile(post, 0.95)
        post_p99 = _percentile(post, 0.99)
        if pre_p95 is None or pre_p99 is None or post_p95 is None or post_p99 is None:
            continue
        p95_ratio = post_p95 / max(pre_p95, 1e-9)
        p99_ratio = post_p99 / max(pre_p99, 1e-9)
        fraction_above = sum(x > pre_p99 for x in post) / len(post)
        pre_status = item["status_pre"]
        post_status = item["status_post"]
        pre_bad = sum(x != 0 for x in pre_status) / len(pre_status) if pre_status else 0.0
        post_bad = sum(x != 0 for x in post_status) / len(post_status) if post_status else 0.0
        status_delta = max(0.0, post_bad - pre_bad)

        # Pre-registered screening rule: require a material tail shift and a
        # non-trivial share of post spans above the pre-period p99. Status-code
        # deterioration is an independent supplementary evidence channel.
        latency_active = p95_ratio >= 1.20 and p99_ratio >= 1.50 and fraction_above >= 0.10
        status_active = status_delta >= 0.05
        if not (latency_active or status_active):
            continue
        sample_factor = min(1.0, math.sqrt(min(len(pre), len(post)) / 100.0))
        latency_score = (math.log1p(min(p99_ratio, 1e4)) * fraction_above * sample_factor
                         if latency_active else 0.0)
        status_score = 2.0 * status_delta * sample_factor if status_active else 0.0
        contribution = latency_score + status_score
        target_calls[target].append({
            "caller": caller,
            "target": target,
            "operation": operation,
            "pre_n": len(pre),
            "post_n": len(post),
            "p95_ratio": round(p95_ratio, 6),
            "p99_ratio": round(p99_ratio, 6),
            "post_fraction_above_pre_p99": round(fraction_above, 6),
            "pre_nonzero_status_rate": round(pre_bad, 6),
            "post_nonzero_status_rate": round(post_bad, 6),
            "evidence_score": round(contribution, 6),
            "latency_active": latency_active,
            "status_active": status_active,
        })

    # Limit repeated operations from one caller: score the three strongest
    # distinct caller-operation observations; caller diversity is retained.
    evidence: Dict[str, dict] = {}
    for target, calls in target_calls.items():
        calls.sort(key=lambda x: (-x["evidence_score"], x["caller"], x["operation"]))
        unique_callers = sorted({x["caller"] for x in calls})
        selected_calls = calls[:3]
        evidence[target] = {
            "score": round(sum(x["evidence_score"] for x in selected_calls), 6),
            "independent_callers": unique_callers,
            "caller_count": len(unique_callers),
            "supporting_calls": selected_calls,
            "all_supporting_call_count": len(calls),
        }

    return {k: sorted(v) for k, v in graph.items()}, pre_span_count, len(edges), evidence


def rank_with_trace_call_evidence(
    log_ranks: Sequence[str], trace_evidence: Dict[str, dict], topology: Dict[str, List[str]]
) -> List[str]:
    """Promote only trace-evidence-bearing downstream callees, then keep log order."""
    active = {s for s, ev in trace_evidence.items() if float(ev.get("score", 0.0)) > 0}
    if not active:
        return list(log_ranks)
    reach = {s: _reachable(topology, s) for s in active}
    # With caller -> callee edges, an evidenced downstream target is preferred
    # over its evidenced upstream caller. This avoids generic sink boosting:
    # only nodes carrying a measured client-span anomaly participate.
    sinks = {
        s: not any(other != s and other in reach.get(s, set()) for other in active)
        for s in active
    }
    promoted = sorted(
        active,
        key=lambda s: (0 if sinks[s] else 1, -float(trace_evidence[s]["score"]), s),
    )
    return promoted + [s for s in log_ranks if s not in active]

def combine_incident_rankings(incidents) -> List[str]:
    """Convert incident-level rankings into one case-level ranking.

    Each incident contributes reciprocal-rank votes (1/rank position). This is
    a transparent aggregation layer required by RCAEval's one-ranking-per-case
    interface; it is not an additional learned model.
    """
    votes: Dict[str, float] = defaultdict(float)
    for incident in incidents:
        for pos, service in enumerate(incident.ranking, start=1):
            votes[service] += 1.0 / pos
    return sorted(votes, key=lambda s: (-votes[s], s))


def _template_evidence_ranking(
    all_events: List[dict],
    flagged_events: List[dict],
    candidates: Sequence[str],
    topology: Dict[str, List[str]],
    t_start_ms: float,
    inject_ms: float,
    bin_ms: float,
    k: float = 3.0,
    delta_ms: float = 500.0,
) -> Tuple[List[str], Dict[str, dict], int]:
    """Rank services using pre-injection-normalised template burst evidence.

    This is an external-benchmark adaptation, not a replacement for the
    synthetic-study v6 result. It uses no answer labels and no post-injection
    traces/metrics. Every log line is a template-frequency observation.
    """
    # Count each (service, template) in one-second bins across the full window.
    series: Dict[Tuple[str, object], Counter] = defaultdict(Counter)
    for event in all_events:
        tid = event.get("template_id")
        b = int((event["ts"] - t_start_ms) // bin_ms)
        if b >= 0:
            series[(event["service"], tid)][b] += 1

    pre_bins = max(1, int((inject_ms - t_start_ms) // bin_ms))
    flagged_keys = set()
    flagged_events = [e for e in flagged_events if e["ts"] >= inject_ms]
    for event in flagged_events:
        b = int((event["ts"] - t_start_ms) // bin_ms)
        flagged_keys.add((event["service"], event.get("template_id"), b))

    # For every flagged template-bin, compute robust excess relative only to
    # the pre-injection baseline. Adjacent bins are jointly checked to preserve
    # the original v6 boundary-burst logic.
    template_peak: Dict[Tuple[str, object], float] = defaultdict(float)
    template_flagged_bins: Dict[Tuple[str, object], set] = defaultdict(set)
    for service, tid, b in flagged_keys:
        counts = series[(service, tid)]
        baseline = [counts.get(i, 0) for i in range(pre_bins)]
        med = statistics.median(baseline)
        mad = statistics.median(abs(x - med) for x in baseline)
        scale = 1.4826 * mad
        threshold = med + k * scale
        current = counts.get(b, 0)
        excess = current - threshold
        z = excess / max(1.0, scale)

        # The detector can flag a two-bin boundary burst where neither bin
        # alone crosses the one-bin threshold.
        if z <= 0:
            pair = current + counts.get(b + 1, 0)
            pair_excess = pair - 2.0 * threshold
            if pair_excess > 0:
                z = pair_excess / max(1.0, 2.0 * scale)

        if z > 0:
            key = (service, tid)
            template_peak[key] = max(template_peak[key], z)
            template_flagged_bins[key].add(b)

    # Collapse repeated bins of the same template to a peak score plus a small
    # persistence bonus; this avoids giving hundreds of nearly identical
    # one-second alerts hundreds of independent votes.
    service_scores: Dict[str, float] = {str(s).lower(): 0.0 for s in candidates}
    first_seen: Dict[str, float] = {}
    incident_support: Counter = Counter()
    for event in flagged_events:
        s = event["service"]
        first_seen[s] = min(first_seen.get(s, float("inf")), event["ts"])
    groups = cluster_events(flagged_events, delta_ms=delta_ms, merge_by_trace=False)
    for group in groups:
        for service in {e["service"] for e in group}:
            incident_support[service] += 1

    for (service, _tid), peak in template_peak.items():
        n_bins = len(template_flagged_bins[(service, _tid)])
        service_scores[service] = service_scores.get(service, 0.0) + math.log1p(peak) * (
            1.0 + 0.15 * math.log1p(n_bins)
        )

    for service in service_scores:
        service_scores[service] += 0.15 * math.log1p(incident_support[service])

    active = {s for s, score in service_scores.items() if score > 0}
    reach = {s: _reachable(topology, s) for s in active}
    sink = {
        s: not any(
            other != s and other in reach[s] and s not in reach.get(other, set())
            for other in active
        )
        for s in active
    }
    # All benchmark candidates are returned. Evidence-bearing topology sinks
    # precede other active services; services without log evidence follow.
    ordered = sorted(
        service_scores,
        key=lambda s: (
            0 if s in active and sink.get(s, False) else 1 if s in active else 2,
            -service_scores[s],
            first_seen.get(s, float("inf")),
            s,
        ),
    )
    details = {
        s: {
            "score": round(service_scores[s], 6),
            "active": s in active,
            "topology_sink": bool(sink.get(s, False)),
            "first_anomaly_ms": first_seen.get(s),
            "incident_support": int(incident_support[s]),
        }
        for s in ordered
    }
    return ordered, details, len(groups)


def run_v6_improved(
    events: List[dict], candidates: Sequence[str], topology: Dict[str, List[str]],
    t_start_ms: float, inject_ms: float, t_end_ms: float, cfg: PipelineConfig,
) -> Tuple[List[str], Dict[str, dict], int, int]:
    """Full-stream, full-pre-injection-baseline log-only adaptation for RCAEval."""
    parser = make_parser()
    parse_events(events, parser)
    detector = TemplateAwareMADDetector(
        bin_ms=cfg.bin_ms,
        window_bins=cfg.window_bins,
        k=cfg.k,
        min_count=cfg.min_count,
        boundary_check=cfg.boundary_check,
    )
    # Unlike the original synthetic pipeline, the detector consumes all log
    # records as observations because RE2-OB has no structured severity field.
    flagged, _flagged_bins = detector.detect(events, candidates, t_start_ms, t_end_ms)
    flagged = [e for e in flagged if e["ts"] >= inject_ms]
    ranks, evidence, n_groups = _template_evidence_ranking(
        events, flagged, candidates, topology, t_start_ms, inject_ms,
        cfg.bin_ms, cfg.k, cfg.delta_ms,
    )
    return ranks, evidence, len(flagged), n_groups



def _template_evidence_ranking_v2(
    all_events: List[dict],
    flagged_events: List[dict],
    candidates: Sequence[str],
    topology: Dict[str, List[str]],
    t_start_ms: float,
    inject_ms: float,
    bin_ms: float,
    k: float = 3.0,
    delta_ms: float = 500.0,
) -> Tuple[List[str], Dict[str, dict], int]:
    """Rank services by robust template evidence; topology is only a tie-breaker.

    Compared with v6_improved, this version removes the hard partition that
    placed every active topological sink ahead of non-sink services. It also
    prevents services with many weakly anomalous templates from accumulating
    an unbounded sum: each service is scored from its three strongest distinct
    template bursts using a robust top-template aggregate. No answer labels,
    post-injection traces, or metric data are consulted.
    """
    series: Dict[Tuple[str, object], Counter] = defaultdict(Counter)
    service_event_volume: Counter = Counter()
    post_event_volume: Counter = Counter()
    for event in all_events:
        service = event["service"]
        tid = event.get("template_id")
        b = int((event["ts"] - t_start_ms) // bin_ms)
        if b >= 0:
            series[(service, tid)][b] += 1
            service_event_volume[service] += 1
            if event["ts"] >= inject_ms:
                post_event_volume[service] += 1

    pre_bins = max(1, int((inject_ms - t_start_ms) // bin_ms))
    flagged_events = [e for e in flagged_events if e["ts"] >= inject_ms]
    flagged_keys = {
        (e["service"], e.get("template_id"), int((e["ts"] - t_start_ms) // bin_ms))
        for e in flagged_events
    }

    template_peak: Dict[Tuple[str, object], float] = defaultdict(float)
    template_flagged_bins: Dict[Tuple[str, object], set] = defaultdict(set)
    for service, tid, b in flagged_keys:
        counts = series[(service, tid)]
        baseline = [counts.get(i, 0) for i in range(pre_bins)]
        med = statistics.median(baseline)
        mad = statistics.median(abs(x - med) for x in baseline)
        scale = 1.4826 * mad
        threshold = med + k * scale
        current = counts.get(b, 0)
        excess = current - threshold
        z = excess / max(1.0, scale)
        if z <= 0:
            pair = current + counts.get(b + 1, 0)
            pair_excess = pair - 2.0 * threshold
            if pair_excess > 0:
                z = pair_excess / max(1.0, 2.0 * scale)
        if z > 0:
            key = (service, tid)
            template_peak[key] = max(template_peak[key], z)
            template_flagged_bins[key].add(b)

    template_scores: Dict[str, List[float]] = defaultdict(list)
    for (service, _tid), peak in template_peak.items():
        n_bins = len(template_flagged_bins[(service, _tid)])
        value = math.log1p(peak) * (1.0 + 0.15 * math.log1p(n_bins))
        template_scores[service].append(value)

    first_seen: Dict[str, float] = {}
    flagged_volume: Counter = Counter()
    for event in flagged_events:
        service = event["service"]
        first_seen[service] = min(first_seen.get(service, float("inf")), event["ts"])
        flagged_volume[service] += 1

    groups = cluster_events(flagged_events, delta_ms=delta_ms, merge_by_trace=False)
    incident_support: Counter = Counter()
    for group in groups:
        for service in {e["service"] for e in group}:
            incident_support[service] += 1

    base_scores: Dict[str, float] = {}
    top_evidence: Dict[str, List[float]] = {}
    flagged_density: Dict[str, float] = {}
    for raw_service in candidates:
        service = str(raw_service).lower()
        values = sorted(template_scores.get(service, []), reverse=True)
        top3 = values[:3]
        top_evidence[service] = top3
        # Average of the strongest distinct templates limits the advantage
        # of high-volume services that generate many weak template alerts.
        base_scores[service] = statistics.mean(top3) if top3 else 0.0
        flagged_density[service] = flagged_volume[service] / max(1, post_event_volume[service])

    active_densities = [flagged_density[s] for s, score in base_scores.items() if score > 0]
    max_density = max(active_densities, default=0.0)
    service_scores: Dict[str, float] = {}
    volume_adjustments: Dict[str, float] = {}
    for service, base_score in base_scores.items():
        if base_score > 0 and max_density > 0:
            # Mild (15% maximum) adjustment for the share of a service's own
            # post-injection log stream retained as anomalous observations.
            # The square root softens rate differences and avoids a hard veto.
            adjustment = 0.85 + 0.15 * math.sqrt(flagged_density[service] / max_density)
        else:
            adjustment = 1.0
        volume_adjustments[service] = adjustment
        service_scores[service] = base_score * adjustment

    active = {s for s, score in service_scores.items() if score > 0}
    reach = {s: _reachable(topology, s) for s in active}
    sink = {
        s: not any(
            other != s and other in reach[s] and s not in reach.get(other, set())
            for other in active
        )
        for s in active
    }

    # Evidence score is the primary criterion. Earlier onset is the secondary
    # criterion. Topological sink status is consulted only for exact evidence
    # and onset ties; it can no longer override stronger log evidence.
    ordered = sorted(
        service_scores,
        key=lambda s: (
            -round(service_scores[s], 8),
            first_seen.get(s, float("inf")),
            0 if sink.get(s, False) else 1,
            s,
        ),
    )
    details = {
        s: {
            "score": round(service_scores[s], 6),
            "top_template_scores": [round(x, 6) for x in top_evidence[s]],
            "distinct_flagged_templates": len(template_scores.get(s, [])),
            "service_event_volume_full_window": int(service_event_volume[s]),
            "post_injection_event_volume": int(post_event_volume[s]),
            "flagged_event_volume": int(flagged_volume[s]),
            "flagged_event_density": round(flagged_density[s], 8),
            "volume_adjustment": round(volume_adjustments[s], 6),
            "active": s in active,
            "topology_sink_tiebreak_only": bool(sink.get(s, False)),
            "first_anomaly_ms": first_seen.get(s),
            "incident_support_diagnostic_only": int(incident_support[s]),
        }
        for s in ordered
    }
    return ordered, details, len(groups)


def run_v6_improved2(
    events: List[dict], candidates: Sequence[str], topology: Dict[str, List[str]],
    t_start_ms: float, inject_ms: float, t_end_ms: float, cfg: PipelineConfig,
) -> Tuple[List[str], Dict[str, dict], int, int]:
    """Full-stream log-only detector with evidence-first, no-sink-priority RCA."""
    parser = make_parser()
    parse_events(events, parser)
    detector = TemplateAwareMADDetector(
        bin_ms=cfg.bin_ms, window_bins=cfg.window_bins, k=cfg.k,
        min_count=cfg.min_count, boundary_check=cfg.boundary_check,
    )
    flagged, _flagged_bins = detector.detect(events, candidates, t_start_ms, t_end_ms)
    flagged = [e for e in flagged if e["ts"] >= inject_ms]
    ranks, evidence, n_groups = _template_evidence_ranking_v2(
        events, flagged, candidates, topology, t_start_ms, inject_ms,
        cfg.bin_ms, cfg.k, cfg.delta_ms,
    )
    return ranks, evidence, len(flagged), n_groups

def process_case(case_dir: Path, variant: str, severity_mode: str, allow_regex_fallback: bool) -> dict:
    task_file = case_dir / "task.json"
    if not task_file.exists():
        raise FileNotFoundError(f"Missing {task_file}")
    task = read_json_limited(task_file)
    case_id = task["case_id"]
    candidates = [str(s).strip().lower() for s in task.get("candidate_services", []) if str(s).strip()]
    if not candidates:
        raise ValueError(f"{case_id}: task.json has no candidate_services")

    files = task.get("files", {})
    logs_path = safe_join(case_dir, files.get("logs", "logs.csv"))
    traces_path = safe_join(case_dir, files.get("traces", "traces.csv"))
    inject_s = float(task["inject_time"])

    cfg = PipelineConfig()
    standard_window = task.get("standard_window", {})
    improved = variant in ("v6_improved", "v6_improved2", "v6_multimodal")
    if improved:
        # RCAEval exposes a fixed pre/post observation window. Use the complete
        # pre-injection segment to estimate the rolling normal template rates.
        t_start_s = float(standard_window.get("start", inject_s - 600.0))
    else:
        # Preserve the original adapter's short warm-up protocol for baselines.
        t_start_s = inject_s - cfg.warmup_bins * cfg.bin_ms / 1000.0
    t_end_s = float(standard_window.get("end", inject_s + 600.0))
    t_start = t_start_s * 1000.0
    t_end = t_end_s * 1000.0
    inject_ms = inject_s * 1000.0

    # For v6_improved, levels are not used as a filter: all log messages are
    # template-frequency observations. `auto` still records any real severity
    # field/keyword evidence in diagnostics without discarding INFO records.
    effective_severity_mode = "auto" if improved else severity_mode
    events, log_stats = read_log_events(logs_path, candidates, t_start, t_end, effective_severity_mode)
    trace_call_evidence = {}
    if variant == "v6_multimodal":
        topology, pre_fault_spans, edge_count, trace_call_evidence = infer_topology_and_trace_call_evidence(
            traces_path, candidates, t_start_s, inject_s, t_end_s
        )
    else:
        topology, pre_fault_spans, edge_count = infer_topology_from_preinjection_traces(
            traces_path, candidates, inject_s
        )

    # Variant definitions preserve the original project components. The public
    # RCAEval logs do not guarantee trace_id, so all variants disable trace merge.
    if variant == "v6_improved":
        detector, ranking = "template_mad", "topology_weighted_evidence"
    elif variant == "v6_improved2":
        detector, ranking = "template_mad", "evidence_first_topology_tiebreak"
    elif variant == "v6_multimodal":
        detector, ranking = "template_mad", "callee_attributed_trace_evidence"
    elif variant == "v6":
        detector, ranking = "template_mad", "topology"
    elif variant == "v5":
        detector, ranking = "mad", "topology"
    elif variant == "no_topology":
        detector, ranking = "template_mad", "earliest"
    elif variant == "inhibition":
        detector, ranking = "template_mad", "inhibition"
    elif variant == "static":
        detector, ranking = "static", "topology"
    else:
        raise ValueError(f"Unknown variant: {variant}")

    if not HAVE_DRAIN3 and not allow_regex_fallback:
        raise RuntimeError(
            "Drain3 is not installed. Install it with `python -m pip install drain3` "
            "or pass --allow-regex-fallback for a diagnostic run (not the paper's Drain3 result)."
        )

    evidence_details = {}
    n_incident_groups = 0
    flagged_observations = 0
    if events and variant == "v6_multimodal":
        ranks, evidence_details, flagged_observations, n_incident_groups = run_v6_improved2(
            events, candidates, topology, t_start, inject_ms, t_end, cfg
        )
        ranks = rank_with_trace_call_evidence(ranks, trace_call_evidence, topology)
        n_alerts = n_incident_groups
    elif events and variant == "v6_improved2":
        ranks, evidence_details, flagged_observations, n_incident_groups = run_v6_improved2(
            events, candidates, topology, t_start, inject_ms, t_end, cfg
        )
        n_alerts = n_incident_groups
    elif events and variant == "v6_improved":
        ranks, evidence_details, flagged_observations, n_incident_groups = run_v6_improved(
            events, candidates, topology, t_start, inject_ms, t_end, cfg
        )
        n_alerts = n_incident_groups
    elif events:
        parser = make_parser()
        parse_events(events, parser)
        cfg.detector = detector
        cfg.ranking = ranking
        cfg.use_trace = False
        pipeline = Pipeline(topology=topology, cfg=cfg)
        incidents = pipeline.run(events, candidates, t_start, t_end)
        ranks = combine_incident_rankings(incidents)
        n_alerts = len(incidents)
    else:
        incidents, ranks = [], []
        if variant == "v6_multimodal":
            ranks = rank_with_trace_call_evidence(ranks, trace_call_evidence, topology)
        n_alerts = 0

    baseline_bins = int((inject_ms - t_start) // cfg.bin_ms) if improved else cfg.warmup_bins
    return {
        "case_id": case_id,
        "ranks": ranks,
        "reasoning": (
            f"variant={variant}; severity_mode={effective_severity_mode}; total_events={log_stats['total_events']}; "
            f"keyword_error_events={log_stats['error_events']}; alerts={n_alerts}; "
            f"flagged_observations={flagged_observations}; pre_injection_spans={pre_fault_spans}; "
            f"topology_edges={edge_count}; baseline_bins={baseline_bins}; "
            + ("trace_id_merge=disabled; caller-side trace latency evidence is used for callee attribution"
               if variant == "v6_multimodal" else
               "trace_id_merge=disabled (logs have no trace ID; pre-fault spans are used only for topology)")
        ),
        "model": f"Serikuly-v6-external-{variant}",
        "diagnostics": {
            **log_stats,
            "alerts": n_alerts,
            "flagged_observations": flagged_observations,
            "incident_groups": n_incident_groups,
            "pre_injection_spans": pre_fault_spans,
            "topology_edges": edge_count,
            "trace_id_merge": False,
            "trace_call_evidence_enabled": variant == "v6_multimodal",
            "trace_call_evidence": trace_call_evidence if variant == "v6_multimodal" else None,
            "trace_call_evidence_targets": list(trace_call_evidence) if variant == "v6_multimodal" else [],
            "baseline_bins": baseline_bins,
            "baseline_policy": "full_pre_injection_standard_window" if improved else "legacy_short_warmup",
            "ranking_evidence": evidence_details if improved else None,
        },
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--tasks", required=True, type=Path, help="RCAEval blind task directory, e.g. agent_tasks/re2-ob")
    ap.add_argument("--out", required=True, type=Path, help="Output predictions JSONL")
    ap.add_argument("--variant", choices=["v6", "v6_improved", "v6_improved2", "v6_multimodal", "v5", "no_topology", "inhibition", "static"], default="v6")
    ap.add_argument("--severity-mode", choices=["auto", "column", "regex", "all"], default="auto",
                    help="auto: use level column when present, otherwise message regex; all: treat every log line as ERROR")
    ap.add_argument("--allow-regex-fallback", action="store_true",
                    help="Allow the project's regex template parser if Drain3 is unavailable; diagnostic only")
    ap.add_argument("--limit", type=int, default=0,
                    help="Process only the first N cases (smoke test); 0 means all cases")
    args = ap.parse_args()

    if not args.tasks.is_dir():
        ap.error(f"Task directory does not exist: {args.tasks}")
    case_dirs = sorted(p for p in (args.tasks / "cases").iterdir() if p.is_dir())
    if not case_dirs:
        ap.error(f"No cases found under {args.tasks / 'cases'}")
    if args.limit > 0:
        case_dirs = case_dirs[:args.limit]

    args.out.parent.mkdir(parents=True, exist_ok=True)
    start_all = time.perf_counter()
    diag_path = args.out.with_suffix(args.out.suffix + ".diagnostics.jsonl")
    n_failed = 0
    with args.out.open("w", encoding="utf-8") as pred_f, diag_path.open("w", encoding="utf-8") as diag_f:
        for case_dir in case_dirs:
            t0 = time.perf_counter()
            try:
                result = process_case(case_dir, args.variant, args.severity_mode, args.allow_regex_fallback)
                wall = time.perf_counter() - t0
                prediction = {k: result[k] for k in ("case_id", "ranks", "reasoning", "model")}
                prediction["usage"] = {"wall_time_s": round(wall, 6)}
                pred_f.write(json.dumps(prediction, ensure_ascii=False) + "\n")
                diagnostics = {"case_id": result["case_id"], **result["diagnostics"], "wall_time_s": round(wall, 6)}
                diag_f.write(json.dumps(diagnostics, ensure_ascii=False) + "\n")
                print(f"{result['case_id']}: alerts={result['diagnostics']['alerts']} ranks={result['ranks'][:3]} "
                      f"events={result['diagnostics']['total_events']} "
                      f"keyword_hits={result['diagnostics']['error_events']} "
                      f"flagged={result['diagnostics'].get('flagged_observations', 0)} "
                      f"baseline_bins={result['diagnostics']['baseline_bins']} "
                      f"pre_spans={result['diagnostics']['pre_injection_spans']} "
                      f"edges={result['diagnostics']['topology_edges']}")
            except Exception as exc:  # keep a full case-level error record; no silent skip
                n_failed += 1
                case_id = case_dir.name
                try:
                    task = read_json_limited(case_dir / "task.json")
                    case_id = task.get("case_id", case_id)
                except Exception:  # noqa: S110 - fall back to the directory name as case_id
                    pass
                pred_f.write(json.dumps({"case_id": case_id, "ranks": [],
                                         "reasoning": f"PROCESSING_ERROR: {type(exc).__name__}: {exc}",
                                         "model": f"Serikuly-v6-external-{args.variant}"}, ensure_ascii=False) + "\n")
                diag_f.write(json.dumps({"case_id": case_id, "error": f"{type(exc).__name__}: {exc}"},
                                        ensure_ascii=False) + "\n")
                print(f"{case_id}: ERROR {type(exc).__name__}: {exc}", file=sys.stderr)

    total = time.perf_counter() - start_all
    print(f"\nWrote predictions: {args.out}")
    print(f"Wrote diagnostics: {diag_path}")
    print(f"Cases: {len(case_dirs)} | processing errors: {n_failed} | wall time: {total:.2f}s")
    if n_failed:
        print("Some cases failed; inspect diagnostics before evaluating.", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
