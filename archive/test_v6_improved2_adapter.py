"""No-label synthetic tests for the evidence-first v6_improved2 ranker."""
import csv
import json
import tempfile
from pathlib import Path

from rcaeval_v6_agent_improved2 import _template_evidence_ranking_v2, process_case


def _make_events(front_burst: int, db_burst: int):
    events = []
    # 60 seconds of pre-injection normal traffic for both services.
    for sec in range(60):
        ts = sec * 1000.0
        events.append({"ts": ts, "service": "frontend", "message": "normal", "template_id": 1})
        events.append({"ts": ts, "service": "db", "message": "normal", "template_id": 1})
    # Post-injection template bursts. Distinct template IDs have zero baseline.
    for i in range(front_burst):
        events.append({"ts": 60_000.0, "service": "frontend", "message": "front burst", "template_id": 2})
    for i in range(db_burst):
        events.append({"ts": 60_000.0, "service": "db", "message": "db burst", "template_id": 3})
    flagged = [e for e in events if e["ts"] >= 60_000.0]
    return events, flagged


def _rank(front_burst: int, db_burst: int):
    events, flagged = _make_events(front_burst, db_burst)
    # frontend -> db: db is a topology sink. Stronger log evidence must win;
    # sink status is only a tie-breaker in v6_improved2.
    topology = {"frontend": ["db"], "db": []}
    return _template_evidence_ranking_v2(
        events, flagged, ["frontend", "db"], topology,
        t_start_ms=0.0, inject_ms=60_000.0, bin_ms=1000.0,
        k=3.0, delta_ms=500.0,
    )


def main():
    ranks_front, details_front, _ = _rank(front_burst=20, db_burst=6)
    assert ranks_front[0] == "frontend", (ranks_front, details_front)
    assert details_front["db"]["topology_sink_tiebreak_only"] is True

    ranks_db, details_db, _ = _rank(front_burst=6, db_burst=20)
    assert ranks_db[0] == "db", (ranks_db, details_db)

    # Integration test for the new CLI variant branch, using a tiny CSV-only
    # case. This checks parsing, pre-injection topology extraction, and output
    # diagnostics without consulting any benchmark answer file.
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        case = root / "case-0001"
        case.mkdir()
        inject = 1_700_000_060
        task = {
            "case_id": "case-0001",
            "candidate_services": ["frontend", "db"],
            "inject_time": inject,
            "standard_window": {"start": inject - 60, "end": inject + 60},
            "files": {"logs": "logs.csv", "traces": "traces.csv"},
        }
        (case / "task.json").write_text(json.dumps(task), encoding="utf-8")
        with (case / "logs.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["timestamp", "container_name", "message"])
            w.writeheader()
            for sec in range(inject - 60, inject + 60):
                w.writerow({"timestamp": sec, "container_name": "frontend", "message": "normal frontend request"})
                w.writerow({"timestamp": sec, "container_name": "db", "message": "normal db query"})
            for i in range(20):
                w.writerow({"timestamp": inject, "container_name": "frontend", "message": f"frontend burst worker={i}"})
            for i in range(6):
                w.writerow({"timestamp": inject, "container_name": "db", "message": f"db burst worker={i}"})
        with (case / "traces.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["traceID", "spanID", "parentSpanID", "serviceName", "startTime"])
            w.writeheader()
            for i in range(12):
                w.writerow({"traceID": f"t{i}", "spanID": f"p{i}", "parentSpanID": "", "serviceName": "frontend", "startTime": (inject - 30 + i) * 1_000_000})
                w.writerow({"traceID": f"t{i}", "spanID": f"c{i}", "parentSpanID": f"p{i}", "serviceName": "db", "startTime": (inject - 30 + i) * 1_000_000 + 100})
        result = process_case(case, "v6_improved2", "auto", allow_regex_fallback=True)
        assert result["diagnostics"]["baseline_bins"] == 60
        assert result["diagnostics"]["pre_injection_spans"] == 24
        assert result["diagnostics"]["topology_edges"] == 1
        assert result["ranks"][0] == "frontend", result["ranks"]

    print("v6_improved2 tests: PASS")
    print("stronger upstream evidence ->", ranks_front)
    print("stronger sink evidence ->", ranks_db)
    print("CSV integration ->", result["ranks"])


if __name__ == "__main__":
    main()
