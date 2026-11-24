from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from rcaeval_v6_agent_multimodal_v61 import (
    _candidate_indicators,
    _match_indicator,
    _split_metric_column,
    build_joint_ranking,
    compute_metric_evidence,
)


class MetricParsingTests(unittest.TestCase):
    def test_longest_service_prefix_is_used(self):
        services = ["frontend", "frontend-external", "checkoutservice"]
        self.assertEqual(
            _split_metric_column("frontend-external_cpu_usage", services),
            ("frontend-external", "cpu_usage"),
        )

    def test_suffix_matches_task_indicator_alias(self):
        self.assertEqual(_match_indicator("memory_working_set_bytes", ["cpu", "mem", "diskio"]), "mem")
        self.assertEqual(_match_indicator("disk_read_bytes", ["cpu", "mem", "diskio"]), "diskio")

    def test_indicator_candidates_can_be_inferred_from_metrics(self):
        task = {"candidate_services": ["checkoutservice"]}
        indicators = _candidate_indicators(
            task,
            ["time", "checkoutservice_cpu_usage", "checkoutservice_memory_bytes", "checkoutservice_diskio"],
            ["checkoutservice"],
        )
        self.assertEqual(set(indicators), {"cpu", "mem", "diskio"})


class MetricEvidenceTests(unittest.TestCase):
    def test_metric_shift_is_detected_against_pre_injection_baseline(self):
        rows = []
        for i in range(40):
            rows.append({
                "time": 1_700_000_000 + i,
                "checkoutservice_cpu": 20 + (i % 3),
                "frontend_cpu": 30 + (i % 2),
                "checkoutservice_mem": 50 + (i % 2),
            })
        for i in range(40, 80):
            rows.append({
                "time": 1_700_000_000 + i,
                "checkoutservice_cpu": 95 + (i % 3),
                "frontend_cpu": 30 + (i % 2),
                "checkoutservice_mem": 50 + (i % 2),
            })

        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "metrics.csv"
            with path.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
            evidence, stats = compute_metric_evidence(
                path,
                ["checkoutservice", "frontend"],
                ["cpu", "mem"],
                1_700_000_000,
                1_700_000_040,
                1_700_000_079,
            )

        self.assertIn("checkoutservice_cpu", evidence)
        self.assertGreater(evidence["checkoutservice_cpu"]["score"], 0)
        self.assertNotIn("frontend_cpu", evidence)
        self.assertNotIn("checkoutservice_mem", evidence)
        self.assertEqual(stats["active_service_indicator_pairs"], 1)

    def test_no_metric_file_returns_explicit_unavailable_state(self):
        evidence, stats = compute_metric_evidence(
            Path("/this/file/does/not/exist.parquet"), ["checkoutservice"], ["cpu"], 0, 1, 2
        )
        self.assertEqual(evidence, {})
        self.assertFalse(stats["available"])


class JointRankingTests(unittest.TestCase):
    def test_metric_root_can_beat_downstream_latency_symptom(self):
        metric_evidence = {
            "checkoutservice_cpu": {"score": 8.0, "service": "checkoutservice", "indicator": "cpu"},
            "shippingservice_cpu": {"score": 1.0, "service": "shippingservice", "indicator": "cpu"},
        }
        trace_evidence = {
            "shippingservice": {
                "score": 50.0,
                "supporting_calls": [{
                    "evidence_score": 50.0,
                    "latency_active": True,
                    "status_active": False,
                }],
            }
        }
        log_evidence = {
            "shippingservice": {"score": 3.0},
            "checkoutservice": {"score": 1.0},
        }
        ranks, details = build_joint_ranking(
            ["checkoutservice", "shippingservice"],
            ["cpu", "latency"],
            metric_evidence,
            trace_evidence,
            log_evidence,
        )
        self.assertEqual(ranks[0], "checkoutservice_cpu")
        self.assertGreater(details["checkoutservice_cpu"]["score"], details["shippingservice_latency"]["score"])

    def test_trace_evidence_maps_to_latency_not_all_indicators(self):
        ranks, _ = build_joint_ranking(
            ["checkoutservice"],
            ["cpu", "latency", "mem"],
            {},
            {"checkoutservice": {"supporting_calls": [{"evidence_score": 4.0, "latency_active": True}]}},
            {},
        )
        self.assertEqual(ranks[0], "checkoutservice_latency")

    def test_no_trace_sink_reordering_for_unrelated_pairs(self):
        ranks, _ = build_joint_ranking(
            ["caller", "callee"],
            ["cpu", "mem"],
            {"caller_cpu": {"score": 2.0}, "callee_cpu": {"score": 1.0}},
            {"callee": {"score": 99.0, "supporting_calls": [{"evidence_score": 99.0, "latency_active": True}]}},
            {},
        )
        self.assertEqual(ranks[0], "caller_cpu")


if __name__ == "__main__":
    unittest.main(verbosity=2)
