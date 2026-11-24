from __future__ import annotations

import csv
import tempfile
import unittest
from pathlib import Path

from rcaeval_v6_agent_multimodal import (
    _target_service_from_operation,
    infer_topology_and_trace_call_evidence,
    rank_with_trace_call_evidence,
)


class MultimodalTraceEvidenceTests(unittest.TestCase):
    def test_operation_name_maps_to_downstream_service(self):
        candidates = ["frontend", "checkoutservice", "productcatalogservice"]
        self.assertEqual(
            _target_service_from_operation(
                "grpc.hipstershop.ProductCatalogService/GetProduct", candidates
            ),
            "productcatalogservice",
        )
        self.assertEqual(
            _target_service_from_operation(
                "/hipstershop.EmailService/SendOrderConfirmation",
                candidates + ["emailservice"],
            ),
            "emailservice",
        )
        self.assertIsNone(_target_service_from_operation("frontend", candidates))

    def test_downstream_call_anomaly_beats_upstream_and_generic_log_rank(self):
        candidates = ["frontend", "checkoutservice", "productcatalogservice", "shippingservice"]
        rows = []
        counter = 0

        def add(caller: str, operation: str, ts_s: float, duration: float):
            nonlocal counter
            counter += 1
            rows.append({
                "time": f"{int(ts_s * 1_000_000)}",
                "traceID": f"trace-{counter}",
                "spanID": f"span-{counter}",
                "parentSpanID": "",
                "serviceName": caller,
                "operationName": operation,
                "duration": str(duration),
                "statusCode": "0",
            })

        # Pre-injection edge: frontend -> checkoutservice.
        for i in range(60):
            add("frontendservice", "hipstershop.CheckoutService/PlaceOrder", 1705696000 + i, 20.0)
        # Pre-injection edge: checkoutservice -> productcatalogservice.
        for i in range(60):
            add("checkoutservice", "hipstershop.ProductCatalogService/GetProduct", 1705696000 + i, 15.0)
        # After injection both calls get slower, but product-catalog call is the
        # downstream edge. Its service name is not required to emit log rows.
        for i in range(60):
            add("frontendservice", "hipstershop.CheckoutService/PlaceOrder", 1705696100 + i, 200.0)
        for i in range(60):
            add("checkoutservice", "hipstershop.ProductCatalogService/GetProduct", 1705696100 + i, 500.0)

        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "traces.csv"
            with path.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)

            graph, pre_count, edge_count, evidence = infer_topology_and_trace_call_evidence(
                path,
                candidates,
                t_start_s=1705695990.0,
                inject_time_s=1705696100.0,
                t_end_s=1705696200.0,
                min_samples=50,
            )

        self.assertGreater(pre_count, 0)
        self.assertGreaterEqual(edge_count, 2)
        self.assertIn("productcatalogservice", evidence)
        self.assertIn("checkoutservice", evidence)
        ranks = rank_with_trace_call_evidence(
            ["shippingservice", "frontend", "checkoutservice", "productcatalogservice"],
            evidence,
            graph,
        )
        self.assertEqual(ranks[0], "productcatalogservice")

    def test_no_trace_anomaly_preserves_log_ranking(self):
        original = ["shippingservice", "frontend", "productcatalogservice"]
        self.assertEqual(rank_with_trace_call_evidence(original, {}, {}), original)


if __name__ == "__main__":
    unittest.main(verbosity=2)
