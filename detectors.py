"""
detectors.py - Stage 2: anomaly detection on error counts per time bin.

Three detectors are provided so that v5 and v6 architectures can be directly
compared on identical seeds:

  * TemplateAwareMADDetector (v6 proposed) - adaptive per-(service, template_id)
      MAD detector over the last `window_bins` bins (zeros included), with
      fallback template key `UNKNOWN_TEMPLATE` when `template_id` is absent,
      and a scale-consistent cross-bin boundary check against `2 * thr` (and
      `min_count`) so dense bursts straddling a bin boundary are caught without
      doubling the false-positive rate on stationary background noise.
  * BinnedMADDetector (v5 baseline / -template ablation) - adaptive per-service
      MAD detector ignoring template identity.
  * StaticThresholdDetector - fixed per-service threshold calibrated once on
      the warm-up bins (hand-tuned alert rule baseline).
"""

import math
import statistics
from collections import deque
from typing import Dict, Iterable, List, Sequence, Set, Tuple

ERROR_LEVELS = ("ERROR", "CRITICAL", "FATAL")
UNKNOWN_TEMPLATE = -1


def _tpl_key(event: dict):
    tid = event.get("template_id")
    return UNKNOWN_TEMPLATE if tid is None else tid


def _count_bins(events: Iterable[dict], services: Sequence[str], bin_ms: float,
                t_start: float, t_end: float) -> Dict[str, List[int]]:
    n_bins = int((t_end - t_start) // bin_ms) + 1
    counts = {s: [0] * n_bins for s in services}
    for e in events:
        b = int((e["ts"] - t_start) // bin_ms)
        if 0 <= b < n_bins and e["service"] in counts:
            counts[e["service"]][b] += 1
    return counts


def _count_template_bins(
    events: Iterable[dict], services: Sequence[str], bin_ms: float,
    t_start: float, t_end: float
) -> Dict[Tuple[str, object], List[int]]:
    n_bins = int((t_end - t_start) // bin_ms) + 1
    service_set = set(services)
    counts: Dict[Tuple[str, object], List[int]] = {}
    for e in events:
        s = e["service"]
        if s not in service_set:
            continue
        b = int((e["ts"] - t_start) // bin_ms)
        if 0 <= b < n_bins:
            key = (s, _tpl_key(e))
            if key not in counts:
                counts[key] = [0] * n_bins
            counts[key][b] += 1
    return counts


def mad_threshold(history: Sequence[float], k: float) -> float:
    """Robust threshold median + k * 1.4826 * MAD (MAD scaled to sigma for normal data)."""
    med = statistics.median(history)
    mad = statistics.median(abs(x - med) for x in history)
    return med + k * 1.4826 * mad


def _trim_groups_to_onset(groups: Iterable[List[dict]], onset_ms: float, onset_count: int) -> List[dict]:
    """Keep each group's events from the first point where `onset_count` events fall within `onset_ms`."""
    out: List[dict] = []
    for g in groups:
        g.sort(key=lambda e: e["ts"])
        j, onset = 0, None
        for i, e in enumerate(g):
            j = max(j, i)
            while j < len(g) and g[j]["ts"] - e["ts"] <= onset_ms:
                j += 1
            if j - i >= onset_count:
                onset = e["ts"]
                break
        out.extend(g if onset is None else [e for e in g if e["ts"] >= onset])
    return out


def _flag_events(events, flagged: Set[Tuple[str, int]], bin_ms, t_start,
                 onset_ms: float = 500.0, onset_count: int = 5) -> List[dict]:
    """Events of flagged (service, bin) pairs, trimmed to the burst onset."""
    groups: Dict[Tuple[str, int], List[dict]] = {}
    for e in events:
        key = (e["service"], int((e["ts"] - t_start) // bin_ms))
        if key in flagged:
            groups.setdefault(key, []).append(e)
    return _trim_groups_to_onset(groups.values(), onset_ms, onset_count)


def _flag_template_events(
    events: List[dict],
    flagged_tpl: Set[Tuple[str, object, int]],
    bin_ms: float,
    t_start: float,
    onset_ms: float = 500.0,
    onset_count: int = 5,
) -> List[dict]:
    """Events of flagged (service, template_id, bin) triples, trimmed to burst onset."""
    groups: Dict[Tuple[str, object, int], List[dict]] = {}
    for e in events:
        key = (e["service"], _tpl_key(e), int((e["ts"] - t_start) // bin_ms))
        if key in flagged_tpl:
            groups.setdefault(key, []).append(e)
    return _trim_groups_to_onset(groups.values(), onset_ms, onset_count)


class BinnedMADDetector:
    """Service-level adaptive MAD detector (v5 baseline / -template ablation)."""

    def __init__(self, bin_ms: float = 1000.0, window_bins: int = 30, k: float = 3.0,
                 min_count: int = 5, min_history: int = 8,
                 onset_ms: float = 500.0, onset_count: int = 5):
        self.bin_ms, self.window_bins, self.k = bin_ms, window_bins, k
        self.min_count, self.min_history = min_count, min_history
        self.onset_ms, self.onset_count = onset_ms, onset_count

    def threshold(self, history: Sequence[float]) -> float:
        return mad_threshold(history, self.k)

    def detect(self, error_events: List[dict], services: Sequence[str],
               t_start: float, t_end: float) -> Tuple[List[dict], Set[Tuple[str, int]]]:
        counts = _count_bins(error_events, services, self.bin_ms, t_start, t_end)
        flagged: Set[Tuple[str, int]] = set()
        for s in services:
            hist: deque = deque(maxlen=self.window_bins)
            for b, c in enumerate(counts[s]):
                if len(hist) < self.min_history or c < self.min_count:
                    hist.append(c)  # cannot be anomalous: skip the median computation
                    continue
                thr = self.threshold(hist)
                if c > thr:
                    flagged.add((s, b))
                    hist.append(statistics.median(hist))
                else:
                    hist.append(c)
        return _flag_events(
            error_events, flagged, self.bin_ms, t_start,
            onset_ms=self.onset_ms, onset_count=self.onset_count,
        ), flagged


class TemplateAwareMADDetector:
    """Template-aware adaptive MAD detector (v6 proposed).

    Maintains an independent rolling baseline per (service, template_id) pair
    so noisy background templates do not inflate the threshold of rare root-cause
    templates. Missing `template_id` values map to `UNKNOWN_TEMPLATE`. For
    bursts split across a bin edge (b-1, b), the two-bin total (2 * bin_ms) is
    checked against `2 * thr` and `min_count` so boundary-straddling bursts are
    caught without triggering on stationary background noise.
    """

    def __init__(self, bin_ms: float = 1000.0, window_bins: int = 30, k: float = 3.0,
                 min_count: int = 5, min_history: int = 8, boundary_check: bool = True,
                 onset_ms: float = 500.0, onset_count: int = 5):
        self.bin_ms, self.window_bins, self.k = bin_ms, window_bins, k
        self.min_count, self.min_history = min_count, min_history
        self.boundary_check = boundary_check
        self.onset_ms, self.onset_count = onset_ms, onset_count

    def threshold(self, history: Sequence[float]) -> float:
        return mad_threshold(history, self.k)

    def detect(self, error_events: List[dict], services: Sequence[str],
               t_start: float, t_end: float) -> Tuple[List[dict], Set[Tuple[str, int]]]:
        tpl_counts = _count_template_bins(error_events, services, self.bin_ms, t_start, t_end)
        flagged_tpl: Set[Tuple[str, object, int]] = set()
        flagged_svc_bins: Set[Tuple[str, int]] = set()

        for (s, tid), series in tpl_counts.items():
            hist: deque = deque(maxlen=self.window_bins)
            for b, c in enumerate(series):
                if len(hist) < self.min_history or c == 0:
                    hist.append(c)  # empty bins are never anomalous: skip the median computation
                    continue
                prev_c = series[b - 1] if b > 0 else 0
                boundary_candidate = (self.boundary_check and prev_c > 0
                                      and (prev_c + c) >= self.min_count
                                      and (s, tid, b - 1) not in flagged_tpl)
                if c < self.min_count and not boundary_candidate:
                    hist.append(c)
                    continue
                thr = self.threshold(hist)
                is_anom = (c > thr and c >= self.min_count)
                if not is_anom and boundary_candidate:
                    if (prev_c + c) > 2.0 * thr:
                        is_anom = True
                        flagged_tpl.add((s, tid, b - 1))
                        flagged_svc_bins.add((s, b - 1))

                if is_anom:
                    flagged_tpl.add((s, tid, b))
                    flagged_svc_bins.add((s, b))
                    hist.append(statistics.median(hist))
                else:
                    hist.append(c)

        events_out = _flag_template_events(
            error_events, flagged_tpl, self.bin_ms, t_start,
            onset_ms=self.onset_ms, onset_count=self.onset_count,
        )
        return events_out, flagged_svc_bins


class StaticThresholdDetector:
    def __init__(self, bin_ms: float = 1000.0, warmup_bins: int = 40,
                 margin: float = 1.2, min_count: int = 5,
                 onset_ms: float = 500.0, onset_count: int = 5):
        self.bin_ms, self.warmup_bins = bin_ms, warmup_bins
        self.margin, self.min_count = margin, min_count
        self.onset_ms, self.onset_count = onset_ms, onset_count

    def detect(self, error_events: List[dict], services: Sequence[str],
               t_start: float, t_end: float) -> Tuple[List[dict], Set[Tuple[str, int]]]:
        counts = _count_bins(error_events, services, self.bin_ms, t_start, t_end)
        flagged: Set[Tuple[str, int]] = set()
        for s in services:
            warm = counts[s][: self.warmup_bins] or [0]
            thr = max(math.ceil(self.margin * max(warm)), self.min_count)
            for b, c in enumerate(counts[s]):
                if c > 0 and c >= thr:
                    flagged.add((s, b))
        return _flag_events(
            error_events, flagged, self.bin_ms, t_start,
            onset_ms=self.onset_ms, onset_count=self.onset_count,
        ), flagged
