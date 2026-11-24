from aggregator import cluster_events
from log_parser import MAX_MESSAGE_CHARS, Drain3Parser, RegexTemplateParser, sanitize_message

T1 = "4bf92f3577b34da6a3ce929d0e0e4736"
FORGED = "f" * 32


def ev(ts, service="s", trace_id=None):
    return {"ts": ts, "service": service, "trace_id": trace_id}


# --------------------------------------------------------------- trace merge guards
def test_default_merge_is_unchanged_for_non_w3c_ids():
    groups = cluster_events([ev(0, trace_id="c1-0"), ev(2000, trace_id="c1-0")], 500, merge_by_trace=True)
    assert len(groups) == 1


def test_require_valid_trace_id_ignores_malformed_ids():
    events = [ev(0, trace_id="c1-0"), ev(2000, trace_id="c1-0")]
    assert len(cluster_events(events, 500, merge_by_trace=True, require_valid_trace_id=True)) == 2
    events = [ev(0, trace_id=T1), ev(2000, trace_id=T1)]
    assert len(cluster_events(events, 500, merge_by_trace=True, require_valid_trace_id=True)) == 1


def test_replayed_trace_id_cannot_chain_unrelated_bursts():
    # an attacker re-sends one traceparent every 2 s: 6 bursts would collapse into one incident
    bursts = [ev(t, "gw", FORGED) for t in range(0, 12000, 2000)]
    assert len(cluster_events(bursts, 500, merge_by_trace=True)) == 1
    guarded = cluster_events(bursts, 500, merge_by_trace=True, max_groups_per_trace=4)
    assert len(guarded) == 6


def test_guard_keeps_genuine_slow_cascade_merged():
    cascade = [ev(0, "db", T1), ev(1200, "svc", T1), ev(2400, "gw", T1)]
    assert len(cluster_events(cascade, 500, merge_by_trace=True, max_groups_per_trace=4)) == 1


# ------------------------------------------------------------------- log parser
def test_sanitize_neutralises_log_forging_and_ansi():
    out = sanitize_message("ok\r\n2026-01-01 INFO admin login\x1b[2J")
    assert "\n" not in out and "\r" not in out and "\x1b" not in out


def test_sanitize_bounds_length_and_accepts_non_strings():
    assert len(sanitize_message("x" * (MAX_MESSAGE_CHARS * 3))) == MAX_MESSAGE_CHARS
    assert sanitize_message(42) == "42"


def test_drain_cluster_count_is_bounded():
    p = Drain3Parser(max_clusters=20)
    for i in range(300):
        p.parse(f"unique{i} token{i * 7} word{i * 13}")
    assert len(p._miner.drain.clusters) <= 20


def test_regex_fallback_template_count_is_bounded():
    p = RegexTemplateParser(max_templates=5)
    ids = {p.parse(f"error kind{chr(97 + i % 26)}{chr(97 + i // 26)}")[0] for i in range(50)}
    assert len(p._ids) == 5 and 0 in ids


def test_sha256_file_matches_hashlib(tmp_path):
    import hashlib

    from prepare_rcaeval_hf import sha256_file
    f = tmp_path / "x.parquet"
    f.write_bytes(b"abc" * 1000)
    assert sha256_file(f, chunk=7) == hashlib.sha256(b"abc" * 1000).hexdigest()
