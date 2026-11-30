"""Run: python tests.py  (plain asserts, no pytest needed)"""

from aggregator import cluster_events
from detectors import BinnedMADDetector, StaticThresholdDetector, TemplateAwareMADDetector
from log_parser import make_parser
from pipeline import Incident, Pipeline, PipelineConfig, parse_events
from rca import rank_earliest, rank_inhibition, rank_topology
from research_metrics import bootstrap_mean_ci, holm_bonferroni, mcnemar_paired, multi_root_metrics
from simulator import SERVICES, TOPOLOGY, Simulator


def ev(ts, service, trace=None, level="ERROR", tid=1, msg="boom"):
    return {
        "ts": ts,
        "service": service,
        "level": level,
        "message": msg,
        "trace_id": trace,
        "template_id": tid,
    }


def test_parser_groups_messages_that_differ_in_numbers():
    p = make_parser()
    a, _ = p.parse("ConnectionPoolExhaustedException: max connections 100 reached")
    b, _ = p.parse("ConnectionPoolExhaustedException: max connections 250 reached")
    assert a == b


def test_mad_ignores_steady_noise_and_flags_spike():
    steady = [ev(b * 1000 + k * 100, "s") for b in range(40) for k in range(4)]
    det = BinnedMADDetector()
    _, flagged = det.detect(steady, ["s"], 0, 39_999)
    assert not flagged
    spike = steady + [ev(30_000 + k * 10, "s") for k in range(30)]
    _, flagged = det.detect(spike, ["s"], 0, 39_999)
    assert ("s", 30) in flagged


def test_mad_floor_when_mad_is_zero():
    quiet = [ev(5_000, "s"), ev(20_000, "s")]
    _, flagged = BinnedMADDetector(min_count=5).detect(quiet, ["s"], 0, 39_999)
    assert not flagged


def test_template_mad_isolates_noisy_background_from_rare_fault():
    # Template 1 has fluctuating background noise (8 or 12/bin -> med=10, MAD=2, thr=18.9);
    # template 2 is silent (0/bin) until bin 30 (5 events).
    noisy = [
        ev(b * 1000 + k * 50, "s", tid=1)
        for b in range(40)
        for k in range([7, 10, 13][b % 3])
    ]
    rare_burst = [ev(30_000 + k * 20, "s", tid=2) for k in range(5)]
    _, flagged_svc = BinnedMADDetector(min_count=5).detect(noisy + rare_burst, ["s"], 0, 39_999)
    _, flagged_tpl = TemplateAwareMADDetector(min_count=5).detect(noisy + rare_burst, ["s"], 0, 39_999)
    assert ("s", 30) not in flagged_svc
    assert ("s", 30) in flagged_tpl


def test_template_mad_handles_missing_template_id_and_bin_boundary():
    # Events without template_id (tid=None) and a burst split across bin 29 (3 events) and bin 30 (3 events)
    quiet = [ev(b * 1000, "s", tid=None) for b in range(25)]
    split_burst = [
        ev(29_850, "s", tid=None), ev(29_900, "s", tid=None), ev(29_950, "s", tid=None),
        ev(30_020, "s", tid=None), ev(30_060, "s", tid=None), ev(30_100, "s", tid=None),
    ]
    _, flagged = TemplateAwareMADDetector(min_count=5, boundary_check=True).detect(
        quiet + split_burst, ["s"], 0, 39_999
    )
    assert ("s", 29) in flagged and ("s", 30) in flagged


def test_static_detector_is_calibrated_on_warmup():
    base = [ev(b * 1000 + k * 100, "s") for b in range(40) for k in range(4)]
    _, flagged = StaticThresholdDetector().detect(base + [ev(50_000 + k, "s") for k in range(30)], ["s"], 0, 59_999)
    assert ("s", 50) in flagged


def test_gap_clustering_and_trace_merge():
    e = [ev(0, "a", "t1"), ev(100, "b"), ev(1500, "c", "t1"), ev(1600, "d")]
    assert len(cluster_events(e, 500)) == 2
    assert len(cluster_events(e, 500, merge_by_trace=True)) == 1


def test_gap_clustering_without_trace_ids():
    e = [ev(0, "a", None), ev(200, "b", None), ev(1200, "c", None)]
    groups = cluster_events(e, 500, merge_by_trace=True)
    assert len(groups) == 2


def test_topology_ranks_sink_first_even_if_it_logs_late():
    events = [ev(0, "payment-service"), ev(10, "orders-service"), ev(20, "api-gateway"), ev(90, "db-cluster")]
    assert rank_earliest(events)[0] == "payment-service"
    assert rank_topology(events, TOPOLOGY)[0] == "db-cluster"


def test_topology_handles_missing_intermediate_service():
    events = [ev(0, "api-gateway"), ev(5, "db-cluster")]
    assert rank_topology(events, TOPOLOGY)[0] == "db-cluster"


def test_topology_handles_cycles():
    topo = {"a": ["b"], "b": ["a", "c"], "c": []}
    assert rank_topology([ev(0, "a"), ev(1, "b"), ev(2, "c")], topo)[0] == "c"
    assert rank_topology([ev(5, "b"), ev(1, "a")], topo)[0] == "a"


def test_inhibition_mutes_callers_with_alerting_direct_callee():
    events = [ev(0, "api-gateway"), ev(5, "orders-service"), ev(9, "payment-service")]
    assert rank_inhibition(events, TOPOLOGY)[0] == "payment-service"


def test_simulator_is_reproducible():
    a = Simulator(5).trial("clean")[0]
    b = Simulator(5).trial("clean")[0]
    assert [(e["ts"], e["service"]) for e in a] == [(e["ts"], e["service"]) for e in b]


def test_pipeline_end_to_end_on_clock_skew():
    events, faults, meta = Simulator(11).trial("clock_skew")
    parse_events([e for e in events if e["level"] == "ERROR"], make_parser())
    incs = Pipeline(TOPOLOGY, PipelineConfig()).run(events, SERVICES, meta["t_start"], meta["t_end"])
    hit = [i for i in incs if i.start - 1000 <= faults[0]["end"] and i.end + 1000 >= faults[0]["start"]]
    assert hit and hit[0].ranking[0] == faults[0]["root"]


def test_multi_root_metrics_separated_and_merged():
    faults = [{"root": "db", "start": 0, "end": 10}, {"root": "cache", "start": 20, "end": 30}]
    def ov(inc, f):
        return inc.start <= f["end"] and inc.end >= f["start"]

    # Case 1: two separate relevant incidents -> union of top-1
    sep_incs = [Incident(0, 10, ["db", "api"], 3), Incident(20, 30, ["cache", "api"], 2)]
    m_sep = multi_root_metrics(sep_incs, faults, ov)
    assert m_sep["precision"] == 1.0 and m_sep["recall"] == 1.0 and m_sep["f1"] == 1.0

    # Case 2: one merged relevant incident -> top-|F| (top-2)
    merged_incs = [Incident(0, 30, ["db", "cache", "api"], 5)]
    m_mrg = multi_root_metrics(merged_incs, faults, ov)
    assert m_mrg["precision"] == 1.0 and m_mrg["recall"] == 1.0 and m_mrg["f1"] == 1.0

    # Case 3: no relevant incidents -> zeros
    m_none = multi_root_metrics([], faults, ov)
    assert m_none["precision"] == 0.0 and m_none["recall"] == 0.0 and m_none["f1"] == 0.0


def test_mcnemar_holm_and_bootstrap():
    result = mcnemar_paired([1, 1, 0, 0], [0, 0, 0, 1])
    assert result["n10"] == 2 and result["n01"] == 1
    adjusted = holm_bonferroni({"a": 0.01, "b": 0.04, "c": 0.03})
    assert adjusted["a"] <= adjusted["b"] <= 1.0
    lo, hi = bootstrap_mean_ci([1.0, 1.0, 0.0, 1.0], n_boot=500, seed=42)
    assert 0.0 <= lo <= hi <= 1.0


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print("ok  ", t.__name__)
    print(f"{len(tests)} tests passed")


def test_mttd_ignores_pre_fault_noise_and_waits_for_bin_close():
    from evaluate import _fault_mttd_ms
    fault = {"root": "db", "start": 10_300.0, "end": 20_000.0}
    # pre-fault noise at 9 800 ms merged into the incident must not count as detection
    inc = Incident(start=9_800.0, end=10_450.0, ranking=["db"], n_events=2,
                   event_ts=(9_800.0, 10_450.0))
    # first event inside the fault is at 10 450 ms -> its 1 s bin closes at 11 000 ms
    assert _fault_mttd_ms([inc], fault, t_start=0.0, bin_ms=1000.0) == 700.0


def test_mttd_none_when_no_incident_event_inside_fault():
    from evaluate import _fault_mttd_ms
    fault = {"root": "db", "start": 10_300.0, "end": 20_000.0}
    inc = Incident(start=9_500.0, end=9_800.0, ranking=["db"], n_events=2, event_ts=(9_500.0, 9_800.0))
    assert _fault_mttd_ms([inc], fault, t_start=0.0, bin_ms=1000.0) is None


def test_longest_call_chain_dag_and_cycle():
    from trace_rca import longest_call_chain
    assert longest_call_chain({}) == 0
    assert longest_call_chain({"a": ["b", "c"], "b": ["d"], "c": ["d"], "d": []}) == 3
    # with a cycle the answer depends on the path, so a per-node cache would be wrong:
    # longest simple path is x -> y -> z -> w (4 services)
    assert longest_call_chain({"x": ["y"], "y": ["z"], "z": ["y", "w"], "w": []}) == 4
    assert longest_call_chain({"z": ["y", "w"], "y": ["z"], "x": ["y"], "w": []}) == 4
