"""
pipeline.py - the four stages wired together.

  1. template mining (done once per event stream, see parse_events)
  2. anomaly detection on per-bin error counts:
       * "template_mad" (v6 proposed): per-(service, template_id) adaptive MAD
       * "mad" (v5 / -template ablation): per-service adaptive MAD
       * "static": calibrated per-service static threshold
  3. gap-based time windows (+ optional trace_id merge)
  4. root-cause ranking (topology / earliest / inhibition)

Different PipelineConfig values give the proposed method, the baselines and the
ablations used in evaluate.py.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Tuple

from aggregator import cluster_events
from detectors import (
    ERROR_LEVELS,
    BinnedMADDetector,
    StaticThresholdDetector,
    TemplateAwareMADDetector,
)
import trace_rca  # noqa: F401  (registers the "trace_path" call-chain ranker in RANKERS)
from rca import RANKERS


@dataclass
class PipelineConfig:
    detector: str = "template_mad"  # "template_mad" | "mad" | "static"
    ranking: str = "topology"       # "topology" | "earliest" | "inhibition" | "trace_path"
    grouping: bool = True           # False: one alert per (service, bin), no correlation
    use_trace: bool = True
    delta_ms: float = 500.0
    trace_gap_ms: float = 3000.0  # DSU trace window (Delta t_trace)
    bin_ms: float = 1000.0
    warmup_bins: int = 40
    window_bins: int = 30
    k: float = 3.0
    min_count: int = 5
    boundary_check: bool = True
    # trace-id merge hardening (see aggregator.py); defaults keep the published behaviour
    require_valid_trace_id: bool = False
    max_groups_per_trace: Optional[int] = None
    onset_ms: float = 500.0
    onset_count: int = 5


@dataclass
class Incident:
    start: float
    end: float
    ranking: List[str]
    n_events: int
    root_template: str = ""
    # sorted timestamps of the incident's events (used for detection latency, not for equality)
    event_ts: Tuple[float, ...] = field(default=(), repr=False, compare=False)


def parse_events(events: List[dict], parser) -> List[dict]:
    """Stage 1: attach cluster id and template to every event."""
    for e in events:
        e["template_id"], e["template"] = parser.parse(e["message"])
    return events


class Pipeline:
    def __init__(self, topology: Dict[str, List[str]], cfg: PipelineConfig = None):
        self.topology = topology
        self.cfg = cfg or PipelineConfig()

    def run(self, events: List[dict], services: Sequence[str], t_start: float, t_end: float) -> List[Incident]:
        c = self.cfg
        errors = [e for e in events if e["level"] in ERROR_LEVELS]
        if c.detector == "template_mad":
            det = TemplateAwareMADDetector(
                c.bin_ms, c.window_bins, c.k, c.min_count,
                boundary_check=c.boundary_check,
                onset_ms=c.onset_ms, onset_count=c.onset_count,
            )
        elif c.detector == "mad":
            det = BinnedMADDetector(
                c.bin_ms, c.window_bins, c.k, c.min_count,
                onset_ms=c.onset_ms, onset_count=c.onset_count,
            )
        else:
            det = StaticThresholdDetector(
                c.bin_ms, c.warmup_bins, min_count=c.min_count,
                onset_ms=c.onset_ms, onset_count=c.onset_count,
            )
        flagged, flagged_bins = det.detect(errors, services, t_start, t_end)

        eval_from = t_start + c.warmup_bins * c.bin_ms  # warm-up bins only build the baseline
        flagged = [e for e in flagged if e["ts"] >= eval_from]

        if not c.grouping:  # one alert per (service, bin)
            groups: Dict[Tuple[str, int], List[dict]] = {}
            for e in flagged:
                groups.setdefault((e["service"], int((e["ts"] - t_start) // c.bin_ms)), []).append(e)
            return [self._incident(g, [g[0]["service"]]) for g in groups.values()]

        ranker = RANKERS[c.ranking]
        incidents = []
        for g in cluster_events(flagged, c.delta_ms, merge_by_trace=c.use_trace,
                                trace_gap_ms=c.trace_gap_ms,
                                require_valid_trace_id=c.require_valid_trace_id,
                                max_groups_per_trace=c.max_groups_per_trace):
            incidents.append(self._incident(g, ranker(g, self.topology)))
        return incidents

    @staticmethod
    def _incident(events: List[dict], ranking: List[str]) -> Incident:
        top = ranking[0]
        first = min((e for e in events if e["service"] == top), key=lambda e: e["ts"])
        ts = tuple(sorted(e["ts"] for e in events))
        return Incident(start=ts[0], end=ts[-1], ranking=ranking, n_events=len(events),
                        root_template=first.get("template", first["message"]), event_ts=ts)
