"""
tracecontext.py - minimal W3C Trace Context (traceparent) support.

Implements the `traceparent` header format of the W3C Trace Context
Recommendation (version 00):

    traceparent = version "-" trace-id "-" parent-id "-" trace-flags
    version     = 2 lowercase hex digits ("00")
    trace-id    = 32 lowercase hex digits, not all zero
    parent-id   = 16 lowercase hex digits, not all zero
    trace-flags = 2 lowercase hex digits; bit 0 (0x01) = "sampled"

Only what the simulator and the trace-aware ranking need is implemented:
id generation, formatting, strict parsing, and the sampled flag.
"""

import re
from dataclasses import dataclass
from typing import Optional

_TRACEPARENT_RE = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
SAMPLED_FLAG = 0x01
INVALID_TRACE_ID = "0" * 32
INVALID_SPAN_ID = "0" * 16


@dataclass(frozen=True)
class SpanContext:
    trace_id: str
    span_id: str
    sampled: bool

    def traceparent(self) -> str:
        return format_traceparent(self.trace_id, self.span_id, self.sampled)


def new_trace_id(rng) -> str:
    """128-bit random trace-id (never all zeros)."""
    while True:
        v = rng.getrandbits(128)
        if v:
            return f"{v:032x}"


def new_span_id(rng) -> str:
    """64-bit random span-id / parent-id (never all zeros)."""
    while True:
        v = rng.getrandbits(64)
        if v:
            return f"{v:016x}"


def format_traceparent(trace_id: str, span_id: str, sampled: bool) -> str:
    flags = SAMPLED_FLAG if sampled else 0
    return f"00-{trace_id}-{span_id}-{flags:02x}"


def parse_traceparent(header: Optional[str]) -> Optional[SpanContext]:
    """Strict parse of a version-00 traceparent header; returns None when invalid.

    Invalid headers (wrong length/case, all-zero ids, version ff) must be
    ignored by a receiver, which then starts a new trace (W3C Trace Context, sec. 3.2/4.3).
    """
    if not header:
        return None
    m = _TRACEPARENT_RE.match(header.strip())
    if not m:
        return None
    version, trace_id, span_id, flags = m.groups()
    if version == "ff" or trace_id == INVALID_TRACE_ID or span_id == INVALID_SPAN_ID:
        return None
    if version == "00" and len(header.strip()) != 55:
        return None
    return SpanContext(trace_id=trace_id, span_id=span_id, sampled=bool(int(flags, 16) & SAMPLED_FLAG))
