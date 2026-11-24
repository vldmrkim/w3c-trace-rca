# Log-based alert correlation and root-cause ranking (v6 — Template-Aware MAD)

```
pip install -r requirements.txt
python -m pytest              # all tests
python main.py                  # explained demo + benchmark (100 trials per scenario, ~1 min)
python main.py --trials 30 --skip-throughput
python benchmark.py --warmups 5 --repeats 30 --lines 200000
```

Pipeline: Drain template mining -> per-(service, template_id) adaptive MAD detector
on error counts per 1 s bin (with cross-bin boundary check and fallback template handling) ->
gap-based time windows (+ optional trace_id merge) -> call-graph ranking (transitive closure,
cycles handled).
Baselines: raw static alerts, earliest-error, Alertmanager-style inhibition.
Ablations: `-template` (v5 service-level MAD), `-MAD`, `-trace`, `-topology`.
Everything runs on synthetic data (seeded, reproducible).

## What the benchmark shows (100 trials/scenario, seed 1)

* `clean`, `clock_skew`, `concurrent`: Template-aware MAD (`proposed` v6) achieves
  88.0–91.0% strict single-fragment localization (`AC@1`), with multi-root
  `P = R = F1 = 0.935` (`Top-2 Recall = 0.960`) on `concurrent` faults.
  Compared with service-level MAD (`-template`, 92.0–96.0%), decomposing by template
  isolates low-volume fault signatures from noisy background templates, while slightly
  increasing background gateway incident splits (`3.27–3.38` vs `2.65–2.71` false incidents/trial).
  Exact paired McNemar tests with Holm-Bonferroni correction confirm no statistically
  significant difference between v6 and v5 (`p_holm >= 0.078` across all scenarios).
* `slow_cascade` (hop delay > window): trace_id merge recovers 89.0% localization
  (`F1 = 0.930`) vs 1.0% for `alertmanager_like` (`p_holm = 3.88e-26`).
* `no_fault_drift`: Template-aware MAD reduces false incidents per trial to `9.41` vs
  `12.07` for static thresholds (`35.32` for `raw_static`).
* `lost_root_logs`: 0.0% across all log-based methods (structural observability boundary).

## Research reproducibility additions

* `research_metrics.py` implements set-based multi-root Precision/Recall/F1
  (empty set for 0 relevant incidents, `top-|F|` for 1 merged relevant incident,
  and union of `top-1` across `>= 2` relevant incidents), Top-k Recall, exact paired
  McNemar tests, Holm-Bonferroni correction, and seeded bootstrap CIs.
* `benchmark.py` performs warm-up and repeated end-to-end measurements and reports
  p50/p95/p99, throughput, Python/platform information, and tracemalloc memory.

## External benchmark adapter (RCAEval)

An experimental adapter is provided in `rcaeval_v6_agent_multimodal.py`. See
`RCAEval_EXTERNAL_EVALUATION.md` for the full protocol. It supports the v6
Template-aware MAD configuration, the v5 service-level MAD baseline, and
ranking ablations on RCAEval's anonymised `re2-ob` task view.

Important: RCAEval's released log rows do not guarantee trace IDs. This
external track therefore disables trace-ID merging and derives the service
call graph only from pre-injection spans. It does not validate the Trace-ID
merging stage of the full synthetic v6 pipeline.

## Project layout

* `rcaeval_v6_agent_multimodal.py` — the maintained RCAEval adapter (all variants: `v6`, `v5`, `no_topology`, `inhibition`, `static`, `v6_improved*`, `v6_multimodal`).
* `rcaeval_v6_agent_multimodal_v61.py` — v6.1 (best result on RE2-OB: service AC@1 0.84, AC@5 1.00 on 90 cases).
* `safe_io.py` — path-traversal / size-limit guards for untrusted task directories.
* `tests/` — run with `python -m pytest` (coverage: `python -m pytest --cov=.`).
* `archive/` — superseded adapter versions kept for reference only.
* `results/` — generated predictions and scores (git-ignored).

## W3C Trace Context extension and sensitivity experiments (added)

```
python main.py --trials 100 --seed 1 > results_new/results_100_trials_v6_reproduced.txt   # Tables 2-10
python experiments_w3c.py --trials 100 --seed 1 --out results_new/w3c_results.json      # Tables 5, 11-14 (~5 min)
python make_figures.py results_new                                                        # Figures 3-5
python -m pytest                                                                          # 60 tests
```

* `tracecontext.py` - W3C `traceparent` (version 00) generation and strict parsing.
* `simulator_w3c.py` - request-level workload: trace-id/span-id/parent-id propagation, context loss on
  call edges, head-based sampling, incomplete log correlation, faults at any non-entry service,
  random layered topologies (40 services used in the paper).
* `trace_rca.py` - call graph derived from span parent/child links; call-chain ranker (`ranking="trace_path"`).
* `evaluate_w3c.py`, `experiments_w3c.py` - paired harness and experiments E1-E6.
* `PipelineConfig.trace_gap_ms` exposes the DSU trace window (default 3000 ms, unchanged behaviour).

Reproducibility: all synthetic results are deterministic and identical under Python 3.10.16 and
3.13.18 with drain3 0.9.11 (and with the regex fallback). Proposed v6 ESR@1 is 95/93/95/95 %
(clean/clock_skew/concurrent/slow_cascade); earlier figures of 89/91/88/89 % could not be
reproduced with this code.
