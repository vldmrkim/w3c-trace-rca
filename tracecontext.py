"""
tracecontext.py - W3C Trace Context (traceparent / tracestate) support.

Implements the `traceparent` header of the W3C Trace Context Recommendation
(version 00, with the Level 2 `random` flag) and the `tracestate` header:

    traceparent = version "-" trace-id "-" parent-id "-" trace-flags
    version     = 2 lowercase hex digits ("00"; "ff" is forbidden)
    trace-id    = 32 lowercase hex digits, not all zero
    parent-id   = 16 lowercase hex digits, not all zero
    trace-flags = 2 lowercase hex digits; bit 0 (0x01) = "sampled",
                  bit 1 (0x02) = "random" (Level 2: trace-id is random)

Security-relevant behaviour (W3C Trace Context, "Security Considerations"
and "Privacy Considerations"):

  * headers are length-capped before any parsing (MAX_TRACEPARENT_LEN,
    MAX_TRACESTATE_LEN), so oversized input is rejected in O(1);
  * invalid headers are ignored and the receiver starts a new trace;
  * higher (future) versions are parsed forward-compatibly: the first 55
    characters must follow the version-00 layout, followed by "-" or end;
  * `tracestate` is validated (key/value grammar, at most 32 list-members,
    no duplicate keys) and is never propagated if invalid;
  * ids for production use come from a CSPRNG (`secrets`); the seeded
    `random.Random` path exists only for reproducible simulation;
  * `inbound_context` applies a trust-boundary policy: for requests from an
    untrusted client the incoming `sampled` decision is never honoured
    (otherwise a client can force 100 % sampling and overload the tracing
    backend), and the trace can be restarted entirely.
"""

import re
import secrets
from dataclasses import dataclass
from typing import Callable, List, Optional, Tuple

_TRACEPARENT_V00_RE = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
SAMPLED_FLAG = 0x01
RANDOM_FLAG = 0x02  # Trace Context Level 2
INVALID_TRACE_ID = "0" * 32
INVALID_SPAN_ID = "0" * 16
TRACEPARENT_V00_LEN = 55
MAX_TRACEPARENT_LEN = 256   # generous room for future versions; anything longer is rejected unparsed
MAX_TRACESTATE_LEN = 512    # propagation limit recommended by the spec
MAX_TRACESTATE_MEMBERS = 32

_TS_SIMPLE_KEY = r"[a-z][_0-9a-z\-*/]{0,255}"
_TS_MULTI_KEY = r"[a-z0-9][_0-9a-z\-*/]{0,240}@[a-z][_0-9a-z\-*/]{0,13}"
_TS_KEY_RE = re.compile(rf"^(?:{_TS_SIMPLE_KEY}|{_TS_MULTI_KEY})$")
_TS_VALUE_RE = re.compile(r"^[\x20-\x2b\x2d-\x3c\x3e-\x7e]{0,255}[\x21-\x2b\x2d-\x3c\x3e-\x7e]$")
_TRACE_ID_RE = re.compile(r"^[0-9a-f]{32}$")


@dataclass(frozen=True)
class SpanContext:
    trace_id: str
    span_id: str
    sampled: bool
    random: bool = False  # Level 2 flag: the trace-id was generated randomly

    def traceparent(self) -> str:
        return format_traceparent(self.trace_id, self.span_id, self.sampled, self.random)


# ---------------------------------------------------------------------------- ids
def new_trace_id(rng=None) -> str:
    """128-bit trace-id (never all zeros).

    rng=None uses the OS CSPRNG (`secrets`), which is what a real service must do.
    Passing a seeded `random.Random` is for reproducible simulation only: such
    ids are predictable and must not be used outside the simulator.
    """
    bits = secrets.randbits if rng is None else rng.getrandbits
    while True:
        v = bits(128)
        if v:
            return f"{v:032x}"


def new_span_id(rng=None) -> str:
    """64-bit span-id / parent-id (never all zeros); see new_trace_id for `rng`."""
    bits = secrets.randbits if rng is None else rng.getrandbits
    while True:
        v = bits(64)
        if v:
            return f"{v:016x}"


def is_valid_trace_id(trace_id: Optional[str]) -> bool:
    """True for a W3C trace-id: 32 lowercase hex digits, not all zero."""
    return bool(trace_id) and bool(_TRACE_ID_RE.match(trace_id)) and trace_id != INVALID_TRACE_ID


# --------------------------------------------------------------------- traceparent
def format_traceparent(trace_id: str, span_id: str, sampled: bool, random: bool = False) -> str:
    flags = (SAMPLED_FLAG if sampled else 0) | (RANDOM_FLAG if random else 0)
    return f"00-{trace_id}-{span_id}-{flags:02x}"


def parse_traceparent(header: Optional[str]) -> Optional[SpanContext]:
    """Strict parse of a traceparent header; returns None when invalid.

    Invalid headers (wrong length/case, all-zero ids, version ff, oversized
    input) must be ignored by a receiver, which then starts a new trace
    (W3C Trace Context, sec. 3.2 / 4.3). A higher version is accepted if its
    first 55 characters follow the version-00 layout and the next character,
    if any, is "-" (forward compatibility, sec. 3.2.4).
    """
    if not header or len(header) > MAX_TRACEPARENT_LEN:
        return None
    header = header.strip(" \t")
    version = header[:2]
    if version == "00":
        candidate = header
    else:
        if len(header) < TRACEPARENT_V00_LEN:
            return None
        if len(header) > TRACEPARENT_V00_LEN and header[TRACEPARENT_V00_LEN] != "-":
            return None
        candidate = header[:TRACEPARENT_V00_LEN]
    m = _TRACEPARENT_V00_RE.match(candidate)
    if not m:
        return None
    version, trace_id, span_id, flags = m.groups()
    if version == "ff" or trace_id == INVALID_TRACE_ID or span_id == INVALID_SPAN_ID:
        return None
    f = int(flags, 16)
    return SpanContext(trace_id=trace_id, span_id=span_id,
                       sampled=bool(f & SAMPLED_FLAG), random=bool(f & RANDOM_FLAG))


# ---------------------------------------------------------------------- tracestate
def parse_tracestate(header: Optional[str]) -> Optional[List[Tuple[str, str]]]:
    """Validate a tracestate header and return its list-members in order.

    Returns [] for an absent/empty header and None for an invalid one (oversized,
    more than 32 members, bad key/value, duplicate key). An invalid tracestate
    must not be propagated; the traceparent itself stays usable.
    """
    if header is None or header.strip(" \t") == "":
        return []
    if len(header) > MAX_TRACESTATE_LEN:
        return None
    members: List[Tuple[str, str]] = []
    seen = set()
    for raw in header.split(","):
        item = raw.strip(" \t")
        if not item:
            continue  # empty list-members are allowed and ignored
        key, sep, value = item.partition("=")
        if not sep or not _TS_KEY_RE.match(key) or not _TS_VALUE_RE.match(value) or key in seen:
            return None
        seen.add(key)
        members.append((key, value))
        if len(members) > MAX_TRACESTATE_MEMBERS:
            return None
    return members


def format_tracestate(members: List[Tuple[str, str]], max_len: int = MAX_TRACESTATE_LEN) -> str:
    """Serialise list-members, dropping entries from the end until the header fits `max_len`.

    Entries longer than 128 characters are dropped first, as the spec recommends.
    """
    items = [f"{k}={v}" for k, v in members]
    while items and len(",".join(items)) > max_len:
        long_idx = [i for i, it in enumerate(items) if len(it) > 128]
        items.pop(long_idx[-1] if long_idx else -1)
    return ",".join(items)


# --------------------------------------------------------------- trust boundary
INGRESS_POLICIES = ("trust", "resample", "restart")


def inbound_context(header: Optional[str], *, trusted: bool, policy: str = "resample",
                    sampler: Callable[[], bool] = lambda: False, rng=None) -> Tuple[SpanContext, bool]:
    """Context a service adopts for an inbound request; returns (context, continued).

    The returned SpanContext describes the *parent* (incoming) side: its span_id
    is the caller's span id when the trace is continued, or a fresh root id when
    a new trace is started. `continued` tells whether the incoming trace-id is kept.

    trusted=True (internal hop, e.g. authenticated by mTLS): the header is honoured.
    trusted=False (edge, public client) applies `policy`:
      "trust"    - honour the header (unsafe; the experimental baseline);
      "resample" - keep the incoming trace-id for correlation, but ignore the
                   client's sampled flag and decide locally with `sampler()`;
      "restart"  - discard the header and start a new trace.
    Invalid or missing headers always start a new trace.
    """
    if policy not in INGRESS_POLICIES:
        raise ValueError(f"unknown ingress policy {policy!r}")
    ctx = parse_traceparent(header)
    if ctx is not None and (trusted or policy == "trust"):
        return ctx, True
    if ctx is not None and policy == "resample":
        return SpanContext(ctx.trace_id, ctx.span_id, sampled=sampler(), random=ctx.random), True
    return SpanContext(new_trace_id(rng), new_span_id(rng), sampled=sampler(), random=rng is None), False
