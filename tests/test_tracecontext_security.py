import random

import pytest

from tracecontext import (
    MAX_TRACEPARENT_LEN,
    MAX_TRACESTATE_MEMBERS,
    SpanContext,
    format_traceparent,
    format_tracestate,
    inbound_context,
    is_valid_trace_id,
    new_span_id,
    new_trace_id,
    parse_traceparent,
    parse_tracestate,
)

SPEC = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
TID = "4bf92f3577b34da6a3ce929d0e0e4736"


# ------------------------------------------------------------------ traceparent
def test_oversized_header_is_rejected_before_parsing():
    assert parse_traceparent(SPEC + "-" + "a" * MAX_TRACEPARENT_LEN) is None


def test_version_00_must_be_exactly_55_chars():
    assert parse_traceparent(SPEC + "-extra") is None


def test_future_version_is_parsed_forward_compatibly():
    ctx = parse_traceparent("cc" + SPEC[2:] + "-what-the-future-holds")
    assert ctx is not None and ctx.trace_id == TID and ctx.sampled


def test_future_version_needs_dash_after_55_chars():
    assert parse_traceparent("cc" + SPEC[2:] + "x") is None


def test_future_version_shorter_than_55_is_rejected():
    assert parse_traceparent("cc" + SPEC[2:-1]) is None


def test_random_flag_level2_roundtrip():
    hdr = format_traceparent(TID, "00f067aa0ba902b7", sampled=False, random=True)
    assert hdr.endswith("-02")
    ctx = parse_traceparent(hdr)
    assert ctx.random and not ctx.sampled


def test_unknown_flag_bits_are_ignored():
    ctx = parse_traceparent(SPEC[:-2] + "ff")
    assert ctx.sampled and ctx.random


def test_csprng_ids_are_valid_and_distinct():
    ids = {new_trace_id() for _ in range(200)}
    assert len(ids) == 200 and all(is_valid_trace_id(t) for t in ids)
    assert len(new_span_id()) == 16


def test_seeded_ids_are_reproducible_for_simulation():
    assert new_trace_id(random.Random(1)) == new_trace_id(random.Random(1))


@pytest.mark.parametrize("bad", [None, "", "0" * 32, TID.upper(), TID[:-1], "bg123abc", "c1f-3"])
def test_is_valid_trace_id_rejects_non_w3c(bad):
    assert not is_valid_trace_id(bad)


# ------------------------------------------------------------------- tracestate
def test_tracestate_valid_members_in_order():
    assert parse_tracestate("rojo=00f067aa0ba902b7, congo=t61rcWkgMzE") == [
        ("rojo", "00f067aa0ba902b7"), ("congo", "t61rcWkgMzE")]


def test_tracestate_multi_tenant_key_and_empty_members():
    assert parse_tracestate("tenant1@vendor=v,,") == [("tenant1@vendor", "v")]


def test_tracestate_absent_is_empty_list():
    assert parse_tracestate(None) == [] and parse_tracestate("  ") == []


@pytest.mark.parametrize("bad", [
    "Upper=1",            # uppercase key
    "k=",                 # empty value
    "k=a,k=b",            # duplicate key
    "k=va=lue",           # '=' not allowed in value
    "k=a,b",              # member without '='
    "k=" + "a" * 600,     # oversized header
])
def test_tracestate_invalid_is_rejected(bad):
    assert parse_tracestate(bad) is None


def test_tracestate_too_many_members_is_rejected():
    hdr = ",".join(f"k{i}=v" for i in range(MAX_TRACESTATE_MEMBERS + 1))
    assert parse_tracestate(hdr) is None


def test_format_tracestate_truncates_long_entries_first():
    members = [("a", "1"), ("big", "x" * 200), ("b", "2")]
    out = format_tracestate(members, max_len=20)
    assert "big" not in out and out == "a=1,b=2"


# --------------------------------------------------------------- trust boundary
def test_untrusted_client_cannot_force_sampling():
    ctx, continued = inbound_context(SPEC, trusted=False, policy="resample", sampler=lambda: False)
    assert continued and ctx.trace_id == TID and not ctx.sampled


def test_untrusted_restart_discards_client_trace_id():
    ctx, continued = inbound_context(SPEC, trusted=False, policy="restart", rng=random.Random(0))
    assert not continued and ctx.trace_id != TID and is_valid_trace_id(ctx.trace_id)


def test_trusted_hop_is_honoured():
    ctx, continued = inbound_context(SPEC, trusted=True, policy="restart")
    assert continued and ctx == SpanContext(TID, "00f067aa0ba902b7", True, False)


def test_invalid_header_always_starts_new_trace():
    ctx, continued = inbound_context("garbage", trusted=True, sampler=lambda: True)
    assert not continued and ctx.sampled and ctx.random


def test_unknown_policy_is_an_error():
    with pytest.raises(ValueError):
        inbound_context(SPEC, trusted=False, policy="yolo")
