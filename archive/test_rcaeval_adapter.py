import csv
import json
import tempfile
import unittest
from pathlib import Path

from rcaeval_v6_agent import (
    _numeric_epoch_ms,
    classify_level,
    infer_topology_from_preinjection_traces,
    map_service,
    process_case,
)


class RCAEvalAdapterTests(unittest.TestCase):
    def test_timestamp_units(self):
        self.assertAlmostEqual(_numeric_epoch_ms("1700000000"), 1700000000000.0)
        self.assertAlmostEqual(_numeric_epoch_ms("1700000000000"), 1700000000000.0)
        self.assertAlmostEqual(_numeric_epoch_ms("1700000000000000"), 1700000000000.0)

    def test_service_mapping(self):
        self.assertEqual(map_service("frontend-7f8d9c", ["frontend", "checkoutservice"]), "frontend")
        self.assertEqual(map_service("checkoutservice", ["frontend", "checkoutservice"]), "checkoutservice")
        self.assertIsNone(map_service("unknown-pod", ["frontend", "checkoutservice"]))

    def test_regex_severity(self):
        self.assertEqual(classify_level({"message": "Payment failed with timeout"}, "regex"), "ERROR")
        self.assertEqual(classify_level({"message": "Payment request accepted"}, "regex"), "INFO")
        self.assertEqual(classify_level({"level": "INFO", "message": "ERROR in payload"}, "auto"), "INFO")
        self.assertEqual(classify_level({"error": "true", "message": "x"}, "auto"), "ERROR")

    def test_topology_uses_only_preinjection_spans(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "traces.csv"
            with path.open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=["time", "traceID", "spanID", "serviceName", "parentSpanID"])
                w.writeheader()
                w.writerow({"time": "1699999990", "traceID": "a", "spanID": "1", "serviceName": "frontend", "parentSpanID": ""})
                w.writerow({"time": "1699999991", "traceID": "a", "spanID": "2", "serviceName": "payment", "parentSpanID": "1"})
                w.writerow({"time": "1700000001", "traceID": "b", "spanID": "3", "serviceName": "payment", "parentSpanID": "4"})
                w.writerow({"time": "1700000001", "traceID": "b", "spanID": "4", "serviceName": "frontend", "parentSpanID": ""})
            graph, n_spans, n_edges = infer_topology_from_preinjection_traces(path, ["frontend", "payment"], 1700000000)
            self.assertEqual(graph["frontend"], ["payment"])
            self.assertEqual(n_spans, 2)
            self.assertEqual(n_edges, 1)

    def test_end_to_end_blind_case(self):
        # End-to-end smoke test. The regex parser is deliberately permitted here;
        # this validates the adapter wiring, not the paper's Drain3 benchmark.
        with tempfile.TemporaryDirectory() as td:
            case = Path(td) / "re2-ob-test"
            case.mkdir()
            inject = 1700000000
            task = {
                "case_id": "re2-ob-test",
                "inject_time": inject,
                "standard_window": {"start": inject - 600, "end": inject + 120},
                "candidate_services": ["frontend", "payment"],
                "files": {"logs": "logs.csv", "traces": "traces.csv"},
            }
            (case / "task.json").write_text(json.dumps(task), encoding="utf-8")
            with (case / "logs.csv").open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=["timestamp", "container_name", "message"])
                w.writeheader()
                # Pre-injection normal rows (warm-up).
                for sec in range(inject - 40, inject):
                    w.writerow({"timestamp": sec * 1000, "container_name": "frontend", "message": "INFO request accepted"})
                # Abnormal, bursty errors in both upstream and downstream service.
                for offset in range(10):
                    for i in range(6):
                        ts = (inject + offset) * 1000 + i * 50
                        w.writerow({"timestamp": ts, "container_name": "frontend", "message": f"ERROR upstream timeout id={i}"})
                        w.writerow({"timestamp": ts + 10, "container_name": "payment", "message": f"ERROR database connection failed id={i}"})
            with (case / "traces.csv").open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=["time", "traceID", "spanID", "serviceName", "parentSpanID"])
                w.writeheader()
                for i in range(10):
                    w.writerow({"time": inject - 20 + i, "traceID": f"t{i}", "spanID": "1", "serviceName": "frontend", "parentSpanID": ""})
                    w.writerow({"time": inject - 20 + i, "traceID": f"t{i}", "spanID": "2", "serviceName": "payment", "parentSpanID": "1"})
            out = process_case(case, "v6", "regex", allow_regex_fallback=True)
            self.assertEqual(out["case_id"], "re2-ob-test")
            self.assertGreater(out["diagnostics"]["error_events"], 0)
            self.assertGreater(out["diagnostics"]["topology_edges"], 0)
            self.assertIn("payment", out["ranks"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
