# External evaluation of v6 on RCAEval (RE2-OB)

> **Status (v0.7.0).** This is the original run protocol. Of the variants below,
> only `v6` was scored on all 90 cases (`results/scores/score_v6_re2ob.json`);
> the `v5`, `no_topology` and `inhibition` runs were not kept. The reported
> real-data results are the later variants listed in the README
> (`v6_improved2`, `v6_multimodal`, `v6.1`), scored with the same blind protocol.

## What this experiment tests

This adapter runs the existing v6 Template-aware MAD detector on RCAEval's anonymised blind task view, then applies the existing topological sink ranker. It also supports the v5 service-level MAD baseline and two ranking ablations.

**Important protocol boundary:** RCAEval's released `logs.csv` schema contains `timestamp`, `container_name`, and `message`; a `Trace ID` field is not guaranteed. Accordingly, this external track disables event merging by Trace ID. The service call graph is inferred from spans strictly before injection in `traces.csv`. Therefore the result tests log-template anomaly detection plus topology-based ranking with an externally supplied/pre-fault topology; it does **not** validate the Trace-ID merging contribution. Do not describe it as a full reproduction of all four v6 stages.

The adapter reads only `task.json`, `logs.csv`, and (for topology) `traces.csv` inside anonymised case directories. It never reads the separate `*.answers.jsonl` labels file or source case directory names. It writes RCAEval-compatible predictions JSONL and a separate diagnostics JSONL.

## 1. Install on the machine that can download RCAEval

Python 3.10+ is recommended for this adapter. In PowerShell:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install "RCAEval[agent]" drain3
```

If `Activate.ps1` is blocked by PowerShell policy, run the same commands using `.\.venv\Scripts\python.exe` explicitly instead of activating the environment.

## 2. Export a blind dataset

```powershell
rcaeval-agent export --dataset re2-ob --out agent_tasks
```

The official exporter anonymises case IDs and stores the answer labels in a separate answers file. Do not copy that answers file into the script's working inputs and do not inspect it before generating predictions.

## 3. Run the primary v6 external track

From this project directory:

```powershell
python rcaeval_v6_agent_multimodal.py --tasks agent_tasks\re2-ob --out preds_v6_re2ob.jsonl --variant v6
```

Run the v5 baseline on exactly the same cases:

```powershell
python rcaeval_v6_agent_multimodal.py --tasks agent_tasks\re2-ob --out preds_v5_re2ob.jsonl --variant v5
```

Run the ranking ablations on the same input:

```powershell
python rcaeval_v6_agent_multimodal.py --tasks agent_tasks\re2-ob --out preds_v6_no_topology_re2ob.jsonl --variant no_topology
python rcaeval_v6_agent_multimodal.py --tasks agent_tasks\re2-ob --out preds_v6_inhibition_re2ob.jsonl --variant inhibition
```

The default severity mode is `auto`: use an explicit `level`/`severity` column when present; otherwise identify error-like lines through the documented regular expression in the script. Every run writes a `.diagnostics.jsonl` file with the number of log rows, mapped service names, selected error events, pre-injection spans, inferred call-graph edges, alerts, and per-case time. Review these diagnostics before accepting any score.

`--severity-mode all` is a separate sensitivity experiment that treats every log line as an error event; it is **not** directly comparable to the error-only synthetic evaluation. A regex-parser fallback can be enabled only for debugging with `--allow-regex-fallback`; do not use those results as Drain3 results.

## 4. Score with the official evaluator

```powershell
rcaeval-agent evaluate --tasks agent_tasks\re2-ob --predictions preds_v6_re2ob.jsonl --report-chance --json-out score_v6_re2ob.json --per-case-out per_case_v6_re2ob.jsonl
rcaeval-agent evaluate --tasks agent_tasks\re2-ob --predictions preds_v5_re2ob.jsonl --report-chance --json-out score_v5_re2ob.json --per-case-out per_case_v5_re2ob.jsonl
rcaeval-agent evaluate --tasks agent_tasks\re2-ob --predictions preds_v6_no_topology_re2ob.jsonl --report-chance --json-out score_v6_no_topology_re2ob.json --per-case-out per_case_v6_no_topology_re2ob.jsonl
rcaeval-agent evaluate --tasks agent_tasks\re2-ob --predictions preds_v6_inhibition_re2ob.jsonl --report-chance --json-out score_v6_inhibition_re2ob.json --per-case-out per_case_v6_inhibition_re2ob.jsonl
```

The evaluator reports coverage, service-level AC@1/3/5 and Avg@5, and fault-specific scores. Use its **service-level** metrics when comparing to papers reporting service-level localization. Do not compare the local synthetic exact-set F1 to RCAEval AC@k as if they were the same metric.

## 5. Required reporting in the paper

Report the exact RCAEval release version, dataset subset (RE2-OB), number of successfully processed cases, number of cases with zero detected error events, severity extraction mode, Drain3 version/configuration, topology source (pre-injection spans), trace-ID merge disabled, all hyperparameters, Python/platform/CPU, and both the official score and coverage. Report v6 and v5 on the same case IDs. Keep this table separate from the synthetic experiments (`main.py`: 6 scenarios × 100 trials).

Do not claim that this experiment validates Trace-ID merging. It cannot do so unless the log stream actually contains a reliable trace ID that can be read without post-hoc matching.
