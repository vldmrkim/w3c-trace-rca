# Security model

This project analyses telemetry (logs, spans, `traceparent` / `tracestate`
headers) produced by microservices. Everything it reads is treated as
untrusted: telemetry can be malformed, attacker-influenced or oversized. This
file lists the threats considered, what the code does about them, and what a
production deployment must add.

## Threats and implemented mitigations

| # | Threat | Where | Mitigation in this repository |
|---|---|---|---|
| T1 | Path traversal / symlink redirection in downloaded task directories | `safe_io.safe_join` | Rejects absolute paths, drive letters, `..` escapes, symlinks in every path component |
| T2 | Oversized input exhausting memory | `safe_io.read_bytes_limited`, `check_size` | Limit enforced during the read (no TOCTOU); table limit configurable via `RCA_MAX_TABLE_BYTES` |
| T3 | Malformed or oversized `traceparent` | `tracecontext.parse_traceparent` | Length cap before parsing, strict grammar, all-zero ids and version `ff` rejected, forward-compatible parsing of future versions; invalid header → new trace |
| T4 | Malformed / abusive `tracestate` | `tracecontext.parse_tracestate` | Key/value grammar, ≤ 32 members, no duplicate keys, 512-char propagation limit with spec truncation order |
| T5 | Predictable trace / span ids | `tracecontext.new_trace_id/new_span_id` | OS CSPRNG (`secrets`) by default, Level 2 `random` flag; the seeded RNG path is for simulation only |
| T6 | Client forces sampling (`sampled=1`) to overload the tracing backend | `tracecontext.inbound_context` | Untrusted callers never decide sampling (`resample` / `restart` policies). E7: honouring it multiplies exported spans 9.2× at 1 % sampling |
| T7 | Forged / replayed trace id chains unrelated incidents (correlation poisoning) | `aggregator.cluster_events`, `PipelineConfig` | `restart` at ingress; `max_groups_per_trace` (set to the longest call chain) and `require_valid_trace_id` in the correlation stage. E7: relevant-incident duration 73 s → 4.2 s |
| T8 | Log forging (CR/LF), terminal escape injection, huge messages | `log_parser.sanitize_message` | Control characters replaced, length capped at 4096 |
| T9 | Template explosion from unique messages (memory DoS) | `log_parser.Drain3Parser` | Drain cluster count bounded (LRU, default 10 000); regex fallback bounded too |
| T10 | Label leakage in the blind RCAEval protocol | adapters, `prepare_rcaeval_hf.py` | Answers file never read by adapters; integrity manifest keyed by anonymised case id only |
| T11 | Tampered dataset files | `prepare_rcaeval_hf.py` | SHA-256 of every exported file in `manifest.json` |
| T12 | Vulnerable or hijacked dependencies | CI | `pip-audit` job, Dependabot, ruff `S` (bandit) rules; no `pickle`/`eval`/shell on input |

## Residual risks (not solved here)

* **Flooding at the detection layer.** E7 shows that even with `restart` the
  burst flood lowers ESR@1 (97 % → 62 % on 9 services). Trace context cannot fix
  this; it needs edge rate limiting or per-client quotas.
* **Insider forging inside the trust boundary.** A compromised internal service
  can still emit any trace id. Mitigation: mTLS between services so that
  "trusted" means authenticated, and signed or collector-attested telemetry.
* **pandas / pyarrow parsers** open files themselves; only the pre-check
  `check_size` applies to them.

## Production checklist for a trace-context pipeline

1. Decide trust boundaries explicitly: honour inbound `traceparent` only on
   authenticated internal hops (mTLS); at the public edge use `restart`, or at
   least `resample`.
2. Never put PII, credentials or session tokens into `tracestate` or baggage;
   strip or validate them at the edge (W3C *Privacy Considerations*).
3. Redact PII in logs and span attributes before storage (for example the
   OpenTelemetry Collector `redaction` / `attributes` processors); set retention.
4. Export telemetry over TLS (OTLP/gRPC or HTTP), authenticate exporters to
   the collector, and apply RBAC on the trace backend (Jaeger / Tempo).
5. Rate-limit and cap per-trace span counts in the collector (tail sampling with
   limits) to bound backend load.
6. Pin dependencies (`pip install --require-hashes` in deployment images) and keep
   `pip-audit` in CI.

## Reporting

This is research code. Please report security issues privately to the
repository owner instead of opening a public issue.
