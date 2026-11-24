"""Reproducible multi-root and paired-statistics utilities.

Multi-root candidate set construction matches the evaluation protocol:
  * 0 relevant incidents -> empty predicted set;
  * 1 merged relevant incident -> top-|F| ranked services from that incident;
  * >= 2 relevant incidents -> union of top-1 ranked services across relevant incidents.
Metrics are computed as set-based Precision, Recall, F1, and Top-k Recall.
"""
from __future__ import annotations
import math
import random
from typing import Dict, Sequence, Set, Tuple


def multi_root_metrics(incidents, faults, overlap_fn, k_values=(1, 2, 3)) -> dict:
    truth: Set[str] = {f["root"] for f in faults}
    if not truth:
        return {"precision": 0.0, "recall": 0.0, "f1": 0.0,
                **{f"top{k}_recall": 0.0 for k in k_values}}
    relevant = [inc for inc in incidents if any(overlap_fn(inc, f) for f in faults)]
    if not relevant:
        predicted: Set[str] = set()
    elif len(relevant) == 1:
        predicted = set(relevant[0].ranking[: len(truth)])
    else:
        predicted = {inc.ranking[0] for inc in relevant if inc.ranking}

    tp = len(predicted & truth)
    precision = tp / len(predicted) if predicted else 0.0
    recall = tp / len(truth)
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    out = {"precision": precision, "recall": recall, "f1": f1}
    for k in k_values:
        candidates = {s for inc in relevant for s in inc.ranking[:k]}
        out[f"top{k}_recall"] = len(candidates & truth) / len(truth)
    return out


def _binomial_two_sided_p(n10: int, n01: int) -> float:
    """Exact two-sided McNemar p-value (conditional binomial, p=0.5)."""
    n = n10 + n01
    if n == 0:
        return 1.0
    tail = sum(math.comb(n, i) for i in range(min(n10, n01) + 1)) / (2 ** n)
    return min(1.0, 2.0 * tail)


def mcnemar_paired(a: Sequence[bool], b: Sequence[bool]) -> dict:
    if len(a) != len(b):
        raise ValueError("Paired outcome arrays must have equal length")
    n10 = sum(bool(x) and not bool(y) for x, y in zip(a, b))
    n01 = sum(not bool(x) and bool(y) for x, y in zip(a, b))
    return {"n10": n10, "n01": n01, "p": _binomial_two_sided_p(n10, n01)}


def holm_bonferroni(p_values: Dict[str, float]) -> Dict[str, float]:
    """Return Holm step-down adjusted p-values, preserving input keys."""
    ordered = sorted(p_values.items(), key=lambda kv: kv[1])
    m = len(ordered)
    adjusted = {}
    running = 0.0
    for rank, (name, p) in enumerate(ordered):
        value = min(1.0, (m - rank) * p)
        running = max(running, value)
        adjusted[name] = running
    return adjusted


def bootstrap_mean_ci(values: Sequence[float], n_boot: int = 10000,
                      seed: int = 2026, alpha: float = 0.05) -> Tuple[float, float]:
    if not values:
        return 0.0, 0.0
    rng = random.Random(seed)
    n = len(values)
    means = sorted(sum(values[rng.randrange(n)] for _ in range(n)) / n
                   for _ in range(n_boot))
    lo = means[int((alpha / 2) * n_boot)]
    hi = means[min(n_boot - 1, int((1 - alpha / 2) * n_boot))]
    return lo, hi
