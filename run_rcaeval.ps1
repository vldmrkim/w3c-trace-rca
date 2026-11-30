param(
    [string]$TaskDir = "agent_tasks\re2-ob"
)

$ErrorActionPreference = "Stop"
$variants = @("v6", "v5", "no_topology", "inhibition")

foreach ($variant in $variants) {
    $prediction = "preds_${variant}_re2ob.jsonl"
    $score = "score_${variant}_re2ob.json"
    $perCase = "per_case_${variant}_re2ob.jsonl"

    Write-Host "`n=== Running $variant on $TaskDir ===" -ForegroundColor Cyan
    python .\rcaeval_v6_agent_multimodal.py --tasks $TaskDir --out $prediction --variant $variant
    if ($LASTEXITCODE -ne 0) {
        throw "Prediction generation failed for variant $variant. Inspect the diagnostics JSONL."
    }

    rcaeval-agent evaluate --tasks $TaskDir --predictions $prediction --report-chance --json-out $score --per-case-out $perCase
    if ($LASTEXITCODE -ne 0) {
        throw "RCAEval scoring failed for variant $variant."
    }
}

Write-Host "`nFinished. Compare score_*.json and per_case_*.jsonl; inspect each .diagnostics.jsonl." -ForegroundColor Green
