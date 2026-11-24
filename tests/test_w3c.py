import random

import pytest

from pipeline import Pipeline, PipelineConfig, parse_events
from log_parser import make_parser
from simulator import TOPOLOGY
from simulator_w3c import W3CSimulator, edges_of, random_layered_dag, stale_view, entries_of
from trace_rca import TraceTopology, derive_call_graph, rank_trace_path, span_index
from tracecontext import format_traceparent, new_span_id, new_trace_id, parse_traceparent


# ---------------------------------------------------------------- traceparent
def test_traceparent_roundtrip_and_sampled_flag():
    rng = random.Random(1)
    tid, sid = new_trace_id(rng), new_span_id(rng)
    for sampled in (True, False):
        hdr = format_traceparent(tid, sid, sampled)
        assert len(hdr) == 55 and hdr.startswith("00-")
        ctx = parse_traceparent(hdr)
        assert ctx.trace_id == tid and ctx.span_id == sid and ctx.sampled is sampled


@pytest.mark.parametrize("bad", [
    None, "", "00-" + "0" * 32 + "-00f067aa0ba902b7-01",            # all-zero trace-id
    "00-4bf92f3577b34da6a3ce929d0e0e4736-" + "0" * 16 + "-01",       # all-zero parent-id
    "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",       # forbidden version
    "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",       # uppercase
    "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",        # short trace-id
])
def test_invalid_traceparent_is_rejected(bad):
    assert parse_traceparent(bad) is None


def test_spec_example_is_accepted():
    ctx = parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    assert ctx.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736" and ctx.sampled


# ---------------------------------------------------------------- simulator
def test_context_propagates_along_call_chain_without_loss():
    sim = W3CSimulator(5, TOPOLOGY)
    events, faults, spans, meta = sim.trial(log_ctx_p=1.0, edge_drop_p=0.0, sampling=1.0)
    idx = {s["span_id"]: s for s in spans}
    fault_spans = [s for s in spans if s["error"]]
    assert fault_spans
    for s in fault_spans:
        if s["parent_span_id"]:
            parent = idx[s["parent_span_id"]]
            assert parent["trace_id"] == s["trace_id"]          # same trace across the hop
            assert s["service"] in TOPOLOGY[parent["service"]]  # parent is a real caller


def test_dropped_edge_starts_new_trace():
    sim = W3CSimulator(3, TOPOLOGY)
    events, faults, spans, meta = sim.trial(log_ctx_p=1.0, edge_drop_p=1.0, sampling=1.0)
    assert set(map(tuple, meta["dropped_edges"])) == set(edges_of(TOPOLOGY))
    assert all(s["parent_span_id"] is None for s in spans)   # every hop restarted the trace
    assert derive_call_graph(spans, TOPOLOGY) == {s: [] for s in TOPOLOGY}


def test_sampling_zero_exports_no_spans_but_logs_keep_trace_ids():
    sim = W3CSimulator(4, TOPOLOGY)
    events, faults, spans, meta = sim.trial(log_ctx_p=1.0, sampling=0.0)
    assert spans == []
    assert all(e["trace_id"] for e in events)
    assert all(e["traceparent"].endswith("-00") for e in events)


def test_w3c_simulator_is_reproducible():
    a = W3CSimulator(11, TOPOLOGY).trial(edge_drop_p=0.3, sampling=0.1)
    b = W3CSimulator(11, TOPOLOGY).trial(edge_drop_p=0.3, sampling=0.1)
    assert [e["ts"] for e in a[0]] == [e["ts"] for e in b[0]] and a[2] == b[2]


def test_intermediate_root_pool_excludes_entries_and_sinks():
    sim = W3CSimulator(2, TOPOLOGY)
    for _ in range(5):
        _, faults, _, _ = sim.trial(root_pool="intermediate")
        r = faults[0]["root"]
        assert TOPOLOGY[r] and r not in entries_of(TOPOLOGY)


def test_random_dag_is_reachable_from_gateway():
    topo = random_layered_dag(40, 6, seed=11)
    seen, stack = set(), ["api-gateway"]
    while stack:
        n = stack.pop()
        if n not in seen:
            seen.add(n)
            stack.extend(topo[n])
    assert seen == set(topo) and entries_of(topo) == ["api-gateway"]


def test_stale_view_removes_requested_fraction():
    topo = random_layered_dag(40, 6, seed=11)
    stale = stale_view(topo, 0.3, random.Random(0))
    assert len(edges_of(stale)) == len(edges_of(topo)) - round(0.3 * len(edges_of(topo)))
    assert set(edges_of(stale)) <= set(edges_of(topo))


# ---------------------------------------------------------------- ranking
def test_trace_derived_graph_recovers_full_topology_at_full_sampling():
    sim = W3CSimulator(8, TOPOLOGY)
    _, _, spans, _ = sim.trial(sampling=1.0)
    assert derive_call_graph(spans, TOPOLOGY) == {k: sorted(v) for k, v in TOPOLOGY.items()}


def test_call_chain_ranking_beats_stale_graph_under_skew():
    # db-cluster is the root and logs late; the static graph lost payment->db-cluster
    stale = {k: list(v) for k, v in TOPOLOGY.items()}
    stale["payment-service"] = []
    stale["auth-service"] = []
    spans = [{"trace_id": "t1", "span_id": "a", "parent_span_id": None, "service": "payment-service"},
             {"trace_id": "t1", "span_id": "b", "parent_span_id": "a", "service": "db-cluster"}]
    events = [{"ts": 100.0, "service": "payment-service", "span_id": "a", "trace_id": "t1"},
              {"ts": 300.0, "service": "db-cluster", "span_id": "b", "trace_id": "t1"}]
    from rca import rank_topology
    assert rank_topology(events, stale)[0] == "payment-service"            # stale graph fails
    assert rank_trace_path(events, TraceTopology(stale, span_index(spans)))[0] == "db-cluster"


def test_pipeline_runs_with_trace_topology_end_to_end():
    sim = W3CSimulator(21, TOPOLOGY)
    events, faults, spans, meta = sim.trial(skew_range=(80, 250), root_pool="non_entry")
    parse_events(events, make_parser())
    topo = TraceTopology(derive_call_graph(spans, TOPOLOGY), span_index(spans))
    incs = Pipeline(topo, PipelineConfig(ranking="trace_path")).run(events, sorted(TOPOLOGY), 0.0, meta["t_end"])
    root = faults[0]["root"]
    assert any(i.ranking[0] == root for i in incs)


def test_call_graph_input_excludes_failing_request_spans():
    from trace_rca import pre_fault_spans
    sim = W3CSimulator(8, TOPOLOGY)
    _, faults, spans, _ = sim.trial(sampling=1.0)
    pre = pre_fault_spans(spans, faults)
    assert pre and not any(s["error"] for s in pre)          # no leakage from the incident
    assert len(pre) == sum(not s["error"] for s in spans)    # all normal traffic is kept
    assert pre_fault_spans(spans, []) == spans


def test_attack_is_off_by_default_and_does_not_change_trials():
    a = W3CSimulator(11, TOPOLOGY).trial()
    b = W3CSimulator(11, TOPOLOGY).trial(attack=False, ingress_policy="restart")
    assert a[0] == b[0] and a[2] == b[2]


def test_forged_traceparent_is_replayed_only_under_trust():
    def attack_ids(policy):
        events, _, _, _ = W3CSimulator(5, TOPOLOGY).trial(attack=True, ingress_policy=policy, log_ctx_p=1.0)
        gw = [e for e in events if e["service"] == "api-gateway" and "status 400" in e["message"]]
        return {e["trace_id"] for e in gw}, len(gw)
    ids_trust, n = attack_ids("trust")
    ids_restart, _ = attack_ids("restart")
    assert n > 0
    # under trust one forged id repeats across many requests; under restart ids are fresh
    from collections import Counter
    events, _, _, _ = W3CSimulator(5, TOPOLOGY).trial(attack=True, ingress_policy="trust", log_ctx_p=1.0)
    assert Counter(e["trace_id"] for e in events).most_common(1)[0][1] > 50
    events, _, _, _ = W3CSimulator(5, TOPOLOGY).trial(attack=True, ingress_policy="restart", log_ctx_p=1.0)
    assert Counter(e["trace_id"] for e in events).most_common(1)[0][1] < 5
    assert len(ids_restart) > len(ids_trust)


def test_untrusted_sampled_flag_does_not_amplify_backend_load():
    def attack_spans(policy):
        _, _, spans, _ = W3CSimulator(5, TOPOLOGY).trial(attack=True, ingress_policy=policy, sampling=0.01)
        return sum(1 for s in spans if s.get("attack"))
    assert attack_spans("trust") > 20 * max(1, attack_spans("resample"))


def test_longest_call_chain():
    from trace_rca import longest_call_chain
    assert longest_call_chain(TOPOLOGY) == 4
    assert longest_call_chain({"a": ["b"], "b": ["a"]}) == 2   # cycles are bounded
