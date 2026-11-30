# Distributed traces and service call chains with W3C Trace Context

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.24691518.svg)](https://doi.org/10.5281/zenodo.24691518)

Research code for *Analysis of Data in Microservice Environments: A Study of
Distributed Traces and Service Call Chains Using W3C Trace Context*: log-based
alert correlation and root-cause ranking (v6, template-aware MAD), extended
with W3C `traceparent` propagation, trace-derived call graphs, call-chain
ranking and a security analysis of trace-context-based correlation.

```
python -m venv .venv && .venv/Scripts/activate        # Linux/macOS: source .venv/bin/activate
python -m pip install -r requirements-dev.txt         # core only: requirements.txt
                                                      # exact versions used: requirements-lock.txt
python -m pytest                                       # 111 tests
python main.py --trials 100 --seed 1 --skip-throughput # synthetic benchmark, ~10 s (+ results_new/synth_results.json)
python experiments_w3c.py --trials 100 --seed 1        # E1-E8, ~40 s on 16 cores, ~4 min on 2 (--workers 1 = sequential)
python make_figures.py results_new                     # Figures 3-5 (Fig. 3 reads synth_results.json)
```

All synthetic results are seeded and deterministic; parallel and sequential
runs give identical output. The committed result files were produced with
exactly the commands above; `main.py` without `--skip-throughput` additionally
prints a machine-dependent throughput block. `--json-out PATH` changes where
`main.py` writes the JSON used by Figure 3 (`--json-out ""` disables it). CI (`.github/workflows/ci.yml`) runs ruff (incl.
security rules), the test suite on Python 3.10/3.12/3.13, a 10-trial
reproducibility run and `pip-audit`.

## Evidence levels

The repository contains three kinds of results. Keep them apart when citing.

| Level | Data | What it validates |
|---|---|---|
| Synthetic | `simulator.py`, `simulator_w3c.py` (controlled, ground truth) | all four stages incl. trace-id merging, trace-derived graphs, sampling, context loss, attacks |
| Real benchmark | RCAEval RE2-OB, 90 fault-injection cases (Online Boutique) | detection + ranking on real telemetry; **not** trace-id log merging (RE2 logs carry no trace id) |
| Real W3C testbed | not done yet (planned: OpenTelemetry Demo) | end-to-end `traceparent` in logs and spans |

## Pipeline

Drain template mining → per-(service, template) adaptive MAD detector on
error counts per 1 s bin (cross-bin boundary check) → gap-based time windows
(+ optional trace-id merge, DSU) → call-graph ranking (transitive closure,
cycles handled) or call-chain ranking from span parent links (`trace_path`).
Baselines: raw static alerts, earliest-error, Alertmanager-style inhibition.
Ablations: `-template` (v5 service-level MAD), `-MAD`, `-trace`, `-topology`.

## Synthetic benchmark (`main.py`, 100 trials/scenario, seed 1)

ESR@1 = all true roots correctly ranked first (exact-set rule, `evaluate.is_localized`).
Output: `results_new/results_100_trials_v6_reproduced.txt` (text) and
`results_new/synth_results.json` (same numbers, used by Figure 3).

| Scenario | proposed v6 | -template (v5) | alertmanager_like | earliest_static |
|---|---|---|---|---|
| clean | 95 % | 96 % | 98 % | 49 % |
| clock_skew | 93 % | 94 % | 97 % | 2 % |
| concurrent | 95 % (F1 0.975) | 93 % | 96 % | 17 % |
| slow_cascade | **95 %** | 92 % | 1 % | 1 % |
| lost_root_logs | 0 % | 0 % | 0 % | 0 % |
| no_fault_drift (false incidents/trial) | 9.41 | 9.28 | 12.07 | 12.07 |

Honest reading: on fast cascades the Alertmanager-style baseline is as good
and produces fewer false incidents (0.57 vs 3.38 per trial). The proposed
pipeline wins where trace-id merging is required (slow cascades,
`p_holm = 6e-28`) and under drift. v6 vs v5 is not significantly different
(`p_holm ≥ 0.75`). Earlier README figures (88–91 %) are superseded by these
reproducible numbers.

**Detection latency (MTTD).** Per detected fault: from the fault start to the
end of the 1 s detector bin that holds the first incident event at or after
the fault start (an alert cannot fire before its bin closes; pre-fault noise
merged into an incident does not count). Every method detects 100 % of faults,
and the median MTTD is 0.46–0.52 s for all methods in every scenario, i.e.
about half a bin: all detectors fire in the first bin of the fault, and MTTD
here measures bin quantisation, not detector speed. The proposed detector is
at most one bin slower in a few trials (p90 0.94 s vs 0.85 s on `clean`).
Do not read MTTD differences below one bin as a result; a finer bin or a
streaming detector is needed for that.

## W3C Trace Context experiments (`experiments_w3c.py`)

Output: `results_new/w3c_results.json`. Highlights:

* **E1** trace-context coverage / propagation loss on slow cascades.
* **E2** stale service catalogue: with 30 % of edges missing, the static graph
  drops to 51 % (9 services) / 38 % (40 services), the trace-derived graph
  keeps 96 % / 86 %, call-chain ranking 96 % / 89 %.
* **E3** head sampling: trace-derived ranking holds down to 1 % sampling
  (93 % / 78 %) and collapses at 0.1 % (30 % / 13 %).
* **E4** fault location (sink vs intermediate service).
* **E5** one-at-a-time sensitivity (gap window, trace window, MAD k, skew, hop delay).
* **E6** multi-root metrics on concurrent faults.
* **E7** forged `traceparent` attack (see Security).
* **E8** topology robustness over 10 random 40-service DAGs, stale graph 0.3:
  mean over topologies [min, max across the 10 topologies, **not** a 95 % CI]:
  static 34.2 % [28, 41], trace-derived 92.1 % [86, 96], call-chain 94.5 % [89, 97];
  with 1 % sampling: 33.4 % / 80.4 % / 80.5 %.

The trace-derived graph is learnt only from spans observed **before** the
fault (`trace_rca.pre_fault_spans`); an earlier version also used the spans of
the failing requests. Fixing this changed a single E3 cell by one point.

## Real data: RCAEval RE2-OB (90 cases)

Blind protocol: the adapter never reads the answers file. Scores in
`results/scores/`, predictions and per-case diagnostics in
`results/predictions/`. Smoke runs (only 3 of 90 cases scored) are kept
separately in `results/smoke/` and are not results.

| Variant | Service AC@1 [95 % Wilson] | AC@3 | AC@5 | Indicator AC@1 |
|---|---|---|---|---|
| v6 (logs only) | 0.000 [0.00, 0.04] | 0.000 | 0.000 | 0.000 |
| v6_improved2 | 0.022 [0.01, 0.08] | 0.289 | 0.500 | 0.000 |
| v6_multimodal | 0.622 [0.52, 0.72] | 0.800 | 0.811 | 0.000 |
| v6.1 (metrics + traces) | 0.844 [0.76, 0.91] | 0.978 | 1.000 | 0.300 |
| random (Chance@5) | | | 0.250 | |

Caveats that must accompany these numbers:

* The log-only v6 scores 0 because RE2 logs have neither a level column nor
  trace ids (error events in only 20 of 90 cases), and that run additionally
  failed to read pre-injection spans (0 topology edges; fixed in later variants).
  This is a negative result for log-only RCA without log–trace correlation.
* v6.1 was developed on the same 90 cases; its AC@1 is optimistic until it is
  frozen and re-evaluated on held-out RE2-SS / RE2-TT.
* RE2 `traces.csv` contains `traceID`, `spanID`, `parentSpanID`, `duration`,
  `statusCode` (Jaeger model), so call-chain analysis on real traces is
  possible; see `RCAEval_EXTERNAL_EVALUATION.md` for the protocol.

## Security

See [SECURITY.md](SECURITY.md) for the threat model. In short:

* untrusted task files: path traversal, symlink and size-limit guards (`safe_io.py`);
* untrusted headers: strict, length-capped `traceparent` / `tracestate` parsing,
  CSPRNG ids, Level 2 `random` flag, trust-boundary policy (`tracecontext.inbound_context`);
* untrusted logs: control-character sanitisation, length cap, bounded Drain clusters;
* forged / replayed trace ids: optional `require_valid_trace_id` and
  `max_groups_per_trace` guards in the correlation stage.

E7 result (slow cascades, 9 / 40 services): an attacker replaying one
`traceparent` makes trace-id merging chain the whole trial into one incident
(mean relevant-incident duration 3.7 s → 73 s, 6.6 s → 74 s). The ESR@1 that
stays high in that case (94 % / 76 %) is degenerate. `restart` at the ingress,
or the `max_groups_per_trace` guard when the ingress is not under your
control, restore incident boundaries (4.2 s / 6.7 s). The burst flood itself
still costs localization (62 % / 55 %), which only edge rate limiting can fix.
Honouring an untrusted `sampled=1` at 1 % sampling multiplies exported spans
per trial by 9.2 (54.6 → 502).

## Project layout

* `tracecontext.py` – W3C `traceparent`/`tracestate`, ids, ingress policy.
* `simulator.py`, `simulator_w3c.py` – synthetic workloads (request-level W3C model, attacker).
* `log_parser.py`, `detectors.py`, `aggregator.py`, `rca.py`, `trace_rca.py`, `pipeline.py` – the four stages.
* `evaluate.py`, `evaluate_w3c.py`, `experiments_w3c.py`, `research_metrics.py` – paired evaluation, McNemar + Holm, Wilson/bootstrap CIs.
* `rcaeval_v6_agent_multimodal.py`, `rcaeval_v6_agent_multimodal_v61.py`, `prepare_rcaeval_hf.py`, `trace_probe_rcaeval.py`, `trace_evidence_deep_probe.py` – RCAEval adapter and probes (`requirements-rcaeval.txt`).
* `safe_io.py` – defensive file access for untrusted task directories.
* `archive/` – superseded adapter versions, kept for provenance only.

## License and citation

Code is released under the [MIT License](LICENSE). If you use it, please cite
it via [`CITATION.cff`](CITATION.cff) (GitHub: "Cite this repository"). Each
GitHub release is archived on Zenodo with a version DOI; cite the DOI of the
release the paper's numbers were produced with.

The results reported in the paper were produced with release **v0.8.0**,
archived as <https://doi.org/10.5281/zenodo.24691518>:

> Kim, V., & Serik, K. (2026). *w3c-trace-rca: root-cause analysis over logs and
> distributed traces with W3C Trace Context* (Version 0.8.0) [Computer software].
> Zenodo. https://doi.org/10.5281/zenodo.24691518
