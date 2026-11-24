#!/usr/bin/env python3
"""Experimental v6.1 RCAEval adapter: metrics + logs + traces.

This is a separate experimental adapter. It does not modify the original v6 or
v6_multimodal implementation. It uses only the anonymised task view and its
telemetry; it never opens the neighbouring answers file.

Main changes versus v6_multimodal:
- reads metrics.parquet/csv (the v6 multimodal adapter ignored metrics);
- ranks service-indicator pairs such as checkoutservice_cpu, as required by
  the RCAEval agent evaluator;
- treats client-side trace latency as evidence for a latency indicator, but
  does not automatically promote downstream graph sinks over their callers;
- keeps service-level log evidence as a fallback channel.

The metric thresholds and modality weights below are initial transparent
heuristics. They must be frozen before an independent benchmark evaluation.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
import time
from collections import defaultdict
from pathlib import Path

from safe_io import MAX_TABLE_BYTES, check_size, read_json_limited, safe_join
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

PROJECT_DIR = Path(__file__).resolve().parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))


DEFAULT_INDICATOR_ALIASES = {
    "cpu": ("cpu", "processor", "loadavg"),
    "mem": ("mem", "memory", "ram", "heap", "oom"),
    "diskio": ("disk", "diskio", "iops", "block", "io_wait", "read_bytes", "write_bytes"),
    "latency": ("latency", "duration", "response_time", "rtt", "delay"),
    "socket": ("socket", "tcp", "connection", "connect", "conntrack"),
    "loss": ("loss", "drop", "dropped", "retransmit", "packet_loss"),
}

# The weights are renormalised over modalities that actually produce evidence.
MODALITY_WEIGHTS = {"metric": 0.70, "trace": 0.30}
MIN_PRE_POST_SAMPLES = 10
MIN_MEDIAN_SHIFT_Z = 1.5
MIN_TAIL_SHIFT_Z = 2.0
MIN_OUTSIDE_RATE = 0.25


def _numeric_epoch_seconds(value) -> Optional[float]:
    """Convert Unix seconds/milliseconds/microseconds/nanoseconds or ISO time."""
    if value is None:
        return None
    try:
        x = float(value)
    except (TypeError, ValueError):
        from datetime import datetime, timezone
        try:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        except ValueError:
            return None
    ax = abs(x)
    if ax >= 1e17:
        return x / 1e9
    if ax >= 1e14:
        return x / 1e6
    if ax >= 1e11:
        return x / 1e3
    return x


def _as_strings(value) -> List[str]:
    """Flatten candidate indicator metadata without exposing answer labels."""
    out: List[str] = []
    if value is None:
        return out
    if isinstance(value, str):
        return [value.strip()] if value.strip() else []
    if isinstance(value, Mapping):
        for key in ("name", "indicator", "metric", "id", "value"):
            if key in value and isinstance(value[key], (str, int, float)):
                item = str(value[key]).strip()
                if item:
                    out.append(item)
        if out:
            return out
        for nested in value.values():
            out.extend(_as_strings(nested))
        return out
    if isinstance(value, (list, tuple, set)):
        for item in value:
            out.extend(_as_strings(item))
    return list(dict.fromkeys(out))


def _indicator_kind(value: str) -> Optional[str]:
    """Map common metric suffixes to RCAEval's indicator families."""
    s = re.sub(r"[^a-z0-9]+", "_", str(value).strip().lower()).strip("_")
    if not s:
        return None
    tokens = set(s.split("_"))
    # Order matters: disk I/O and network loss must not be classified as generic
    # I/O or socket metrics merely because their names share tokens.
    if any(token in tokens for token in ("loss", "drop", "dropped", "retransmit", "retransmissions")):
        return "loss"
    for kind in ("cpu", "mem", "diskio", "latency", "socket"):
        aliases = DEFAULT_INDICATOR_ALIASES[kind]
        if any(alias in s for alias in aliases):
            return kind
    if "network" in tokens and ("drop" in tokens or "loss" in tokens):
        return "loss"
    return None


def _candidate_indicators(task: Mapping, metric_columns: Sequence[str], services: Sequence[str]) -> List[str]:
    """Read blind candidate indicator names, falling back to metric suffixes."""
    raw = None
    for key in ("candidate_indicators", "candidate_metrics", "indicators", "indicator_candidates"):
        if task.get(key) is not None:
            raw = task.get(key)
            break
    supplied = _as_strings(raw)

    # Some task-view builds may provide already-combined service_indicator names.
    combined = []
    service_prefixes = sorted([str(s).lower() + "_" for s in services], key=len, reverse=True)
    for item in supplied:
        low = item.lower()
        if any(low.startswith(prefix) for prefix in service_prefixes):
            combined.append(item)
    if combined:
        return list(dict.fromkeys(combined))

    indicators = supplied
    if not indicators:
        inferred: List[str] = []
        for col in metric_columns:
            parsed = _split_metric_column(col, services)
            if parsed:
                _service, suffix = parsed
                kind = _indicator_kind(suffix)
                if kind:
                    inferred.append(kind)
        indicators = inferred

    # If a task supplies arbitrary indicator labels, retain them. If it supplies
    # aliases, preserve the task's exact spelling for evaluator compatibility.
    return list(dict.fromkeys(x for x in indicators if x))


def _split_metric_column(column: str, services: Sequence[str]) -> Optional[Tuple[str, str]]:
    """Split a metric column into the longest matching service and suffix."""
    raw = str(column).strip()
    low = raw.lower()
    for service in sorted((str(s).strip().lower() for s in services), key=len, reverse=True):
        prefix = service + "_"
        if low.startswith(prefix) and len(low) > len(prefix):
            return service, raw[len(prefix):]
        # A few exporters separate service and metric with a dot or dash.
        for sep in (".", "-", "/"):
            prefix = service + sep
            if low.startswith(prefix) and len(low) > len(prefix):
                return service, raw[len(prefix):]
    return None


def _match_indicator(suffix: str, indicators: Sequence[str]) -> Optional[str]:
    """Match a metric suffix to a blind candidate indicator."""
    norm_suffix = re.sub(r"[^a-z0-9]+", "_", suffix.lower()).strip("_")
    suffix_kind = _indicator_kind(suffix)
    # Prefer exact normalized names where the candidate list has them.
    for indicator in indicators:
        norm_indicator = re.sub(r"[^a-z0-9]+", "_", indicator.lower()).strip("_")
        if norm_suffix == norm_indicator:
            return indicator
    # Otherwise match known families, preserving the task's exact candidate name.
    if suffix_kind:
        for indicator in indicators:
            if _indicator_kind(indicator) == suffix_kind:
                return indicator
    # Finally allow a task-specific suffix match for non-standard indicators.
    for indicator in indicators:
        norm_indicator = re.sub(r"[^a-z0-9]+", "_", indicator.lower()).strip("_")
        if norm_indicator and (norm_indicator in norm_suffix or norm_suffix in norm_indicator):
            return indicator
    return None


def _read_metrics_frame(path: Path):
    """Load a metrics table while keeping it as a DataFrame (not row dictionaries)."""
    if not path.exists():
        return None
    try:
        import pandas as pd
    except ImportError as exc:
        raise RuntimeError("Reading metrics requires pandas; install with `python -m pip install pandas pyarrow`") from exc

    suffix = path.suffix.lower()
    if suffix == ".parquet":
        try:
            return pd.read_parquet(path)
        except ImportError as exc:
            raise RuntimeError("Reading metrics.parquet requires pyarrow; install with `python -m pip install pyarrow`") from exc
    if suffix in {".csv", ".tsv"}:
        return pd.read_csv(path, sep="\t" if suffix == ".tsv" else ",")
    if suffix == ".json":
        import pandas as pd
        data = read_json_limited(path)
        return pd.DataFrame(data)
    raise ValueError(f"Unsupported metrics format: {path.name}")


def _robust_metric_score(pre_values: Sequence[float], post_values: Sequence[float]) -> Optional[dict]:
    """Score a two-sided distribution shift against a pre-injection baseline."""
    import numpy as np

    pre = np.asarray(pre_values, dtype=float)
    post = np.asarray(post_values, dtype=float)
    pre = pre[np.isfinite(pre)]
    post = post[np.isfinite(post)]
    if len(pre) < MIN_PRE_POST_SAMPLES or len(post) < MIN_PRE_POST_SAMPLES:
        return None

    pre_med = float(np.median(pre))
    post_med = float(np.median(post))
    pre_q05, pre_q95 = (float(x) for x in np.quantile(pre, [0.05, 0.95]))
    post_q05, post_q95 = (float(x) for x in np.quantile(post, [0.05, 0.95]))
    mad = float(np.median(np.abs(pre - pre_med)))
    q25, q75 = (float(x) for x in np.quantile(pre, [0.25, 0.75]))
    iqr_scale = (q75 - q25) / 1.349
    relative_floor = max(abs(pre_med) * 1e-3, 1e-8)
    scale = max(1.4826 * mad, iqr_scale, relative_floor)

    median_shift_z = abs(post_med - pre_med) / scale
    upper_tail_z = max(0.0, post_q95 - pre_q95) / scale
    lower_tail_z = max(0.0, pre_q05 - post_q05) / scale
    tail_shift_z = max(upper_tail_z, lower_tail_z)
    outside_rate = float(np.mean((post < pre_q05) | (post > pre_q95)))

    # Screen out tiny changes before ranking. Both upward and downward shifts
    # are considered because packet drops/loss and some socket metrics can fall.
    active = (
        median_shift_z >= MIN_MEDIAN_SHIFT_Z
        or tail_shift_z >= MIN_TAIL_SHIFT_Z
        or outside_rate >= MIN_OUTSIDE_RATE
    )
    if not active:
        return None

    sample_factor = min(1.0, math.sqrt(min(len(pre), len(post)) / 100.0))
    score = (
        math.log1p(min(median_shift_z, 100.0))
        + 0.5 * math.log1p(min(tail_shift_z, 100.0))
        + max(0.0, outside_rate - 0.10)
    ) * sample_factor
    return {
        "score": float(score),
        "median_shift_z": float(median_shift_z),
        "tail_shift_z": float(tail_shift_z),
        "post_outside_pre_90pct": outside_rate,
        "pre_n": int(len(pre)),
        "post_n": int(len(post)),
        "pre_median": pre_med,
        "post_median": post_med,
        "active": True,
    }


def compute_metric_evidence(
    metrics_path: Path,
    services: Sequence[str],
    indicators: Sequence[str],
    t_start_s: float,
    inject_time_s: float,
    t_end_s: float,
    frame=None,
) -> Tuple[Dict[str, dict], dict]:
    """Compute blind service-indicator shifts from metrics before/after injection."""
    if frame is None:
        frame = _read_metrics_frame(metrics_path)
    if frame is None or frame.empty:
        return {}, {"available": False, "reason": "metrics file not found or empty", "metric_columns": 0}

    cols = {str(c).strip().lower(): c for c in frame.columns}
    time_key = cols.get("time") or cols.get("timestamp") or cols.get("ts")
    if time_key is None:
        raise ValueError(f"Metrics table {metrics_path.name} has no time/timestamp column")

    ts = frame[time_key].map(_numeric_epoch_seconds)
    pre_mask = (ts >= t_start_s) & (ts < inject_time_s)
    post_mask = (ts >= inject_time_s) & (ts <= t_end_s)
    evidence: Dict[str, dict] = {}
    used_columns = 0
    skipped_columns = 0
    for column in frame.columns:
        if column == time_key:
            continue
        parsed = _split_metric_column(str(column), services)
        if parsed is None:
            skipped_columns += 1
            continue
        service, suffix = parsed
        indicator = _match_indicator(suffix, indicators)
        if indicator is None:
            skipped_columns += 1
            continue
        values = __import__("pandas").to_numeric(frame[column], errors="coerce")
        score = _robust_metric_score(values[pre_mask].to_numpy(), values[post_mask].to_numpy())
        used_columns += 1
        if score is None:
            continue
        pair = f"{service}_{indicator}"
        current = evidence.get(pair)
        # Multiple raw telemetry columns can map to one indicator. Keep the
        # strongest one instead of summing redundant correlated metrics.
        if current is None or score["score"] > current["score"]:
            evidence[pair] = {**score, "service": service, "indicator": indicator,
                              "source_column": str(column)}

    return evidence, {
        "available": True,
        "metric_columns": int(len(frame.columns) - 1),
        "mapped_metric_columns": used_columns,
        "unmapped_metric_columns": skipped_columns,
        "active_service_indicator_pairs": len(evidence),
        "n_pre_rows": int(pre_mask.sum()),
        "n_post_rows": int(post_mask.sum()),
    }


def _percentile_scores(raw: Mapping[str, float]) -> Dict[str, float]:
    """Convert positive raw scores to empirical percentiles with average ties."""
    active = [(k, float(v)) for k, v in raw.items() if math.isfinite(float(v)) and float(v) > 0]
    if not active:
        return {k: 0.0 for k in raw}
    ordered = sorted(active, key=lambda x: x[1])
    n = len(ordered)
    percentiles: Dict[str, float] = {k: 0.0 for k in raw}
    i = 0
    while i < n:
        j = i + 1
        while j < n and ordered[j][1] == ordered[i][1]:
            j += 1
        # Mid-rank percentile; a single active value receives 1.0.
        pct = 1.0 if n == 1 else ((i + j - 1) / 2.0) / (n - 1)
        for idx in range(i, j):
            percentiles[ordered[idx][0]] = pct
        i = j
    return percentiles


def _trace_indicator_scores(trace_evidence: Mapping[str, dict], indicators: Sequence[str]) -> Dict[str, float]:
    """Project caller-side trace evidence onto latency/socket indicator pairs."""
    result: Dict[str, float] = {}
    latency_names = [i for i in indicators if _indicator_kind(i) == "latency"]
    socket_names = [i for i in indicators if _indicator_kind(i) == "socket"]
    for service, payload in trace_evidence.items():
        service = str(service).lower()
        calls = payload.get("supporting_calls", []) or []
        if latency_names:
            latency_score = sum(float(c.get("evidence_score", 0.0)) for c in calls if c.get("latency_active"))
            if latency_score > 0:
                result[f"{service}_{latency_names[0]}"] = latency_score
        if socket_names:
            socket_score = sum(float(c.get("evidence_score", 0.0)) for c in calls if c.get("status_active"))
            if socket_score > 0:
                result[f"{service}_{socket_names[0]}"] = socket_score
    return result


def _service_indicator_parts(pair: str, services: Sequence[str]) -> Tuple[Optional[str], Optional[str]]:
    low = str(pair).lower()
    for service in sorted((str(s).lower() for s in services), key=len, reverse=True):
        prefix = service + "_"
        if low.startswith(prefix) and len(low) > len(prefix):
            return service, str(pair)[len(prefix):]
    return None, None


def build_joint_ranking(
    services: Sequence[str],
    indicators: Sequence[str],
    metric_evidence: Mapping[str, dict],
    trace_evidence: Mapping[str, dict],
    log_service_evidence: Mapping[str, dict],
    explicit_pairs: Sequence[str] = (),
) -> Tuple[List[str], Dict[str, dict]]:
    """Rank service-indicator pairs without a sink-first topology override."""
    pairs = list(explicit_pairs)
    if not pairs:
        pairs = [f"{str(s).lower()}_{str(i)}" for s in services for i in indicators]
    pairs = list(dict.fromkeys(pairs))
    metric_raw = {p: float(metric_evidence.get(p, {}).get("score", 0.0)) for p in pairs}
    trace_raw_map = _trace_indicator_scores(trace_evidence, indicators)
    trace_raw = {p: float(trace_raw_map.get(p, 0.0)) for p in pairs}
    metric_pct = _percentile_scores(metric_raw)
    trace_pct = _percentile_scores(trace_raw)

    has_metric = any(v > 0 for v in metric_raw.values())
    has_trace = any(v > 0 for v in trace_raw.values())
    active_weights = {}
    if has_metric:
        active_weights["metric"] = MODALITY_WEIGHTS["metric"]
    if has_trace:
        active_weights["trace"] = MODALITY_WEIGHTS["trace"]
    total_weight = sum(active_weights.values()) or 1.0

    log_service_rank = {
        str(service).lower(): idx for idx, service in enumerate(log_service_evidence.keys())
    }
    # The v6.1 base log score is intentionally a weak service-level fallback;
    # it does not pretend to identify an indicator. It only breaks ties among
    # equally supported pairs for the same service.
    service_metric_max: Dict[str, float] = defaultdict(float)
    for pair, payload in metric_evidence.items():
        service = str(payload.get("service", pair.rsplit("_", 1)[0])).lower()
        service_metric_max[service] = max(service_metric_max[service], float(payload.get("score", 0.0)))

    details: Dict[str, dict] = {}
    for pair in pairs:
        raw_metric = metric_raw.get(pair, 0.0)
        raw_trace = trace_raw.get(pair, 0.0)
        combined = 0.0
        if has_metric:
            combined += active_weights["metric"] * metric_pct.get(pair, 0.0) / total_weight
        if has_trace:
            combined += active_weights["trace"] * trace_pct.get(pair, 0.0) / total_weight
        service, indicator = _service_indicator_parts(pair, services)
        service = service or pair.split("_", 1)[0]
        indicator = indicator or ""
        log_score = float(log_service_evidence.get(service, {}).get("score", 0.0))
        details[pair] = {
            "score": round(combined, 8),
            "metric_score_raw": round(raw_metric, 8),
            "metric_score_percentile": round(metric_pct.get(pair, 0.0), 8),
            "trace_score_raw": round(raw_trace, 8),
            "trace_score_percentile": round(trace_pct.get(pair, 0.0), 8),
            "log_service_score_diagnostic_only": round(log_score, 8),
            "service": service,
            "indicator": indicator,
        }

    # Stable tie-breaking: stronger metric score, stronger trace score, then
    # existing service-level log rank. Crucially, no graph-sink promotion.
    ranked = sorted(
        pairs,
        key=lambda p: (
            -details[p]["score"],
            -details[p]["metric_score_raw"],
            -details[p]["trace_score_raw"],
            log_service_rank.get(details[p]["service"], 10**9),
            p,
        ),
    )
    return ranked, {p: details[p] for p in ranked}


def process_case_v61(case_dir: Path, severity_mode: str, allow_regex_fallback: bool) -> dict:
    """Run the existing v6 multimodal log/trace branch plus the new metric branch."""
    # Preserve the previous implementation as a separately named, unchanged
    # component. The new ranking stage consumes its evidence, not its final list.
    try:
        import rcaeval_v6_agent_multimodal as v6  # base adapter in the user's project root
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "v6.1 requires rcaeval_v6_agent_multimodal.py and the base project modules "
            "(log_parser.py, pipeline.py, detectors.py, aggregator.py, rca.py). "
            "Keep these files together in the RCA project folder."
        ) from exc
    result = v6.process_case(case_dir, "v6_multimodal", severity_mode, allow_regex_fallback)
    task = read_json_limited(case_dir / "task.json")
    services = [str(s).strip().lower() for s in task.get("candidate_services", []) if str(s).strip()]
    files = task.get("files", {}) or {}
    metrics_name = files.get("metrics", "metrics.parquet")
    metrics_path = check_size(safe_join(case_dir, metrics_name), MAX_TABLE_BYTES)
    inject_s = float(task["inject_time"])
    standard_window = task.get("standard_window", {}) or {}
    t_start_s = float(standard_window.get("start", inject_s - 600.0))
    t_end_s = float(standard_window.get("end", inject_s + 600.0))

    # Read metric names first, then discover indicators from blind metadata or
    # the telemetry itself. This path never consults answers.jsonl.
    frame = _read_metrics_frame(metrics_path)
    metric_columns = list(frame.columns) if frame is not None else []
    indicators = _candidate_indicators(task, metric_columns, services)

    # If candidate indicators are already composite service_indicator names,
    # preserve them and derive their indicator suffixes for trace projection.
    explicit_pairs = [i for i in indicators if any(i.lower().startswith(s + "_") for s in services)]
    if explicit_pairs:
        indicators = list(dict.fromkeys(
            pair[len(pair.split("_", 1)[0]) + 1:] for pair in explicit_pairs
        ))

    metric_evidence, metric_stats = compute_metric_evidence(
        metrics_path, services, indicators, t_start_s, inject_s, t_end_s, frame=frame
    ) if frame is not None else ({}, {"available": False, "reason": "metrics file not found", "metric_columns": 0})

    trace_evidence = result["diagnostics"].get("trace_call_evidence") or {}
    log_service_evidence = result["diagnostics"].get("ranking_evidence") or {}
    trace_indicator_evidence = _trace_indicator_scores(trace_evidence, indicators)
    ranks, joint_details = build_joint_ranking(
        services, indicators, metric_evidence, trace_evidence,
        log_service_evidence, explicit_pairs=explicit_pairs,
    )

    # If neither metrics nor traces support an indicator decision, do not
    # manufacture an indicator ranking from alphabetical order or service logs.
    if not indicators or not ranks or (not metric_evidence and not trace_indicator_evidence):
        result["diagnostics"]["v61_indicator_ranking_available"] = False
        result["diagnostics"]["v61_metric_evidence"] = metric_stats
        result["reasoning"] += "; v6.1 fallback=service-only (no usable indicator candidate list)"
        return result

    result["ranks"] = ranks
    result["model"] = "Serikuly-v6.1-external-multimodal"
    result["reasoning"] = (
        result["reasoning"]
        + f"; metric_pairs={len(metric_evidence)}; indicator_candidates={len(indicators)}; "
          "joint_service_indicator_ranking=metrics+caller_trace; topology_sink_promotion=disabled"
    )
    result["diagnostics"].update({
        "v61_indicator_ranking_available": True,
        "v61_candidate_indicators": indicators,
        "v61_metric_evidence": metric_stats,
        "v61_metric_evidence_top": dict(list(sorted(
            metric_evidence.items(), key=lambda kv: kv[1]["score"], reverse=True
        ))[:15]),
        "v61_joint_ranking_top": dict(list(joint_details.items())[:20]),
        "v61_trace_indicator_evidence": trace_indicator_evidence,
        "v61_modality_weights": MODALITY_WEIGHTS,
        "v61_metric_screen": {
            "min_samples_per_period": MIN_PRE_POST_SAMPLES,
            "min_median_shift_z": MIN_MEDIAN_SHIFT_Z,
            "min_tail_shift_z": MIN_TAIL_SHIFT_Z,
            "min_outside_rate": MIN_OUTSIDE_RATE,
        },
    })
    return result


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--tasks", required=True, type=Path, help="Blind RCAEval task directory, e.g. agent_tasks/re2-ob")
    ap.add_argument("--out", required=True, type=Path, help="Output predictions JSONL")
    ap.add_argument("--severity-mode", choices=["auto", "column", "regex", "all"], default="auto")
    ap.add_argument("--allow-regex-fallback", action="store_true",
                    help="Allow regex template parsing if Drain3 is unavailable; diagnostic only")
    ap.add_argument("--limit", type=int, default=0, help="Process first N cases; 0 means all")
    args = ap.parse_args()

    if not args.tasks.is_dir():
        ap.error(f"Task directory does not exist: {args.tasks}")
    cases_dir = args.tasks / "cases"
    if not cases_dir.is_dir():
        ap.error(f"Missing cases directory: {cases_dir}")
    case_dirs = sorted(p for p in cases_dir.iterdir() if p.is_dir())
    if args.limit > 0:
        case_dirs = case_dirs[:args.limit]
    if not case_dirs:
        ap.error(f"No cases found under {cases_dir}")

    args.out.parent.mkdir(parents=True, exist_ok=True)
    diag_path = args.out.with_suffix(args.out.suffix + ".diagnostics.jsonl")
    started = time.perf_counter()
    failed = 0
    with args.out.open("w", encoding="utf-8") as pred_f, diag_path.open("w", encoding="utf-8") as diag_f:
        for case_dir in case_dirs:
            t0 = time.perf_counter()
            try:
                result = process_case_v61(case_dir, args.severity_mode, args.allow_regex_fallback)
                wall = time.perf_counter() - t0
                prediction = {
                    "case_id": result["case_id"],
                    "ranks": result["ranks"],
                    "reasoning": result["reasoning"],
                    "model": result["model"],
                    "usage": {"wall_time_s": round(wall, 6)},
                }
                diagnostics = {
                    "case_id": result["case_id"],
                    **result["diagnostics"],
                    "wall_time_s": round(wall, 6),
                }
                pred_f.write(json.dumps(prediction, ensure_ascii=False) + "\n")
                diag_f.write(json.dumps(diagnostics, ensure_ascii=False) + "\n")
                print(f"{result['case_id']}: candidates={len(result['ranks'])} "
                      f"top3={result['ranks'][:3]} "
                      f"metric_pairs={result['diagnostics'].get('v61_metric_evidence', {}).get('active_service_indicator_pairs', 0)} "
                      f"time={wall:.2f}s")
            except Exception as exc:  # one malformed case must not be silently skipped
                failed += 1
                case_id = case_dir.name
                try:
                    task = read_json_limited(case_dir / "task.json")
                    case_id = task.get("case_id", case_id)
                except Exception:  # noqa: S110 - fall back to the directory name as case_id
                    pass
                pred_f.write(json.dumps({
                    "case_id": case_id,
                    "ranks": [],
                    "reasoning": f"PROCESSING_ERROR: {type(exc).__name__}: {exc}",
                    "model": "Serikuly-v6.1-external-multimodal",
                }, ensure_ascii=False) + "\n")
                diag_f.write(json.dumps({
                    "case_id": case_id,
                    "error": f"{type(exc).__name__}: {exc}",
                }, ensure_ascii=False) + "\n")
                print(f"{case_id}: ERROR {type(exc).__name__}: {exc}", file=sys.stderr)

    elapsed = time.perf_counter() - started
    print(f"\nPredictions: {args.out}")
    print(f"Diagnostics: {diag_path}")
    print(f"Cases: {len(case_dirs)} | errors: {failed} | total: {elapsed:.2f}s")
    return 2 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
