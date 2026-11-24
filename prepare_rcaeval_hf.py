#!/usr/bin/env python3
"""Build an RCAEval blind task view directly from the Hugging Face Parquet layout.

Expected source layout (one folder per case):
  re2ob_<service>_<fault>_<repetition>/
      metrics.parquet, logs.parquet, traces.parquet, inject_time.txt

The script copies/hard-links telemetry into anonymised case IDs and keeps labels
in the separate <out>/re2-ob.answers.jsonl file, following RCAEval's task schema.
It does not expose answer-bearing source folder names inside the task view.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
from pathlib import Path

DATASET = "re2-ob"
SCHEMA_VERSION = 1
STANDARD_LENGTH_MINUTES = 20
FAULTS = {"cpu", "mem", "disk", "delay", "loss", "socket"}


def find_case_dirs(root: Path) -> list[Path]:
    found = []
    for metrics in root.rglob("metrics.parquet"):
        case_dir = metrics.parent
        if not (case_dir / "inject_time.txt").is_file():
            continue
        if not (case_dir / "logs.parquet").is_file() or not (case_dir / "traces.parquet").is_file():
            continue
        if not case_dir.name.lower().startswith("re2ob_"):
            continue
        if any(p.is_symlink() for p in case_dir.iterdir()):
            continue  # never follow symlinks out of the data root
        found.append(case_dir)
    return sorted(set(found))


def parse_case_name(case_dir: Path) -> tuple[str, str, str]:
    # Example: re2ob_checkoutservice_cpu_1 -> checkoutservice, cpu, 1
    name = case_dir.name
    if not name.lower().startswith("re2ob_"):
        raise ValueError(f"Unexpected RE2-OB case folder name: {name}")
    body = name[6:]
    parts = body.rsplit("_", 2)
    if len(parts) != 3:
        raise ValueError(f"Cannot parse service/fault/repetition from {name}")
    service, fault, repetition = parts
    if not service or fault not in FAULTS or not repetition.isdigit():
        raise ValueError(f"Unsupported RE2-OB case folder name: {name}")
    return service, fault, repetition


def _candidate_indicators(metrics_path: Path) -> list[str]:
    try:
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError(
            "Parquet support is missing. Install it with: python -m pip install pyarrow"
        ) from exc

    columns = pq.ParquetFile(metrics_path).schema.names
    out: list[str] = []
    for col in columns:
        if col in ("time", "time.1") or col.endswith("_latency-50"):
            continue
        if col.endswith("_latency-90"):
            col = col[: -len("-90")]
        if col not in out:
            out.append(col)
    return out


def _hardlink_or_copy(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(src, dst)
    except OSError:
        shutil.copy2(src, dst)


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    """Streaming SHA-256 of a file (integrity record for the exported task view)."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def _indicator_for_fault(fault: str) -> str | None:
    if fault in {"cpu", "mem", "socket"}:
        return fault
    if fault in {"delay", "loss"}:
        return "latency"
    if fault == "disk":
        return "diskio"  # RE2 onward uses <service>_diskio
    return None


def prepare(data_root: Path, out_root: Path, force: bool = False) -> tuple[Path, Path, int]:
    try:
        import pyarrow.parquet as pq  # noqa: F401
    except ImportError as exc:
        raise RuntimeError(
            "Parquet support is missing. Run: python -m pip install pyarrow"
        ) from exc

    sources = find_case_dirs(data_root)
    if not sources:
        examples = list(data_root.rglob("*.parquet"))[:8]
        sample = "\n".join(f"  {p}" for p in examples) or "  (no parquet files found)"
        raise FileNotFoundError(
            f"No RE2-OB case folders found under {data_root}. Parquet files seen:\n{sample}\n"
            "Expected folders named re2ob_<service>_<fault>_<run> with metrics.parquet, "
            "logs.parquet, traces.parquet and inject_time.txt."
        )

    records = []
    for src in sources:
        service, fault, repetition = parse_case_name(src)
        relative_source = f"{service}_{fault}/{repetition}"
        records.append((src, service, fault, repetition, relative_source))

    # Match RCAEval's stable anonymisation order: hash(dataset + ':' + source path).
    records.sort(key=lambda row: hashlib.sha256(f"{DATASET}:{row[4]}".encode()).hexdigest())

    task_dir = out_root / DATASET
    answers_path = out_root / f"{DATASET}.answers.jsonl"
    if task_dir.exists() or answers_path.exists():
        if not force:
            raise FileExistsError(
                f"{task_dir} or {answers_path} already exists. Use --force to replace."
            )
        if task_dir.is_symlink() or task_dir.resolve().parent != out_root.resolve():
            raise ValueError(f"Refusing to delete unexpected path: {task_dir}")
        shutil.rmtree(task_dir, ignore_errors=True)
        if answers_path.exists():
            answers_path.unlink()

    cases_dir = task_dir / "cases"
    cases_dir.mkdir(parents=True, exist_ok=True)
    answers = []
    case_ids = []
    file_hashes: dict[str, dict[str, str]] = {}

    # Import the benchmark's own service naming and indicator scoring helpers.
    try:
        from RCAEval.benchmark.scoring import indicator_ranks, to_service
        from RCAEval.classes.graph import Node
    except ImportError as exc:
        raise RuntimeError(
            "RCAEval is not installed in this Python environment. Install with: "
            'python -m pip install "RCAEval[agent]"'
        ) from exc

    for idx, (src, service, fault, _repetition, relative_source) in enumerate(records, start=1):
        case_id = f"{DATASET}-{idx:04d}"
        dest = cases_dir / case_id
        dest.mkdir(parents=True, exist_ok=True)

        inject_path = src / "inject_time.txt"
        inject_text = inject_path.read_text(encoding="utf-8").strip().splitlines()[0]
        inject_time = int(float(inject_text))
        indicators = _candidate_indicators(src / "metrics.parquet")
        services = sorted({to_service(c) for c in indicators})
        indicator = _indicator_for_fault(fault)
        indicator_nodes = indicator_ranks(indicators)
        answer_in_candidates = service in services
        indicator_in_candidates = (
            indicator is not None and Node(service, indicator) in indicator_nodes
        )
        if not answer_in_candidates:
            print(f"WARNING {case_id}: root-cause service {service!r} not in candidate services")

        files = {
            "metrics": "metrics.parquet",
            "logs": "logs.parquet",
            "traces": "traces.parquet",
        }
        for file_name in files.values():
            _hardlink_or_copy(src / file_name, dest / file_name)
        # keyed by anonymised case_id only: the source path encodes the answer
        file_hashes[case_id] = {name: sha256_file(dest / name) for name in files.values()}

        half_window = STANDARD_LENGTH_MINUTES * 60 // 2
        task = {
            "schema_version": SCHEMA_VERSION,
            "case_id": case_id,
            "dataset": DATASET,
            "system": "Online Boutique",
            "inject_time": inject_time,
            "standard_window": {
                "start": inject_time - half_window,
                "end": inject_time + half_window,
            },
            "files": files,
            "candidate_services": services,
            "candidate_indicators": indicators,
            "answer_format": (
                "Write one JSON line per case to a predictions file: "
                '{"case_id": "<case_id>", "ranks": ["<candidate>", ...]}, '
                "most likely root cause first. Candidate values must come from candidate_services "
                "or candidate_indicators."
            ),
        }
        (dest / "task.json").write_text(json.dumps(task, indent=2), encoding="utf-8")

        answers.append({
            "case_id": case_id,
            "dataset": DATASET,
            "source": relative_source,
            "service": service,
            "fault": fault,
            "indicator": indicator,
            "answer_in_candidates": answer_in_candidates,
            "indicator_in_candidates": indicator_in_candidates,
            "n_candidate_services": len(services),
            "n_candidate_indicators": len(indicators),
        })
        case_ids.append(case_id)

    manifest = {
        "schema_version": SCHEMA_VERSION,
        "dataset": DATASET,
        "system": "Online Boutique",
        "n_cases": len(case_ids),
        "case_ids": case_ids,
        "file_sha256": file_hashes,
        "answer_format": "One JSONL row per case with case_id and ranked candidate services.",
    }
    (task_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    out_root.mkdir(parents=True, exist_ok=True)
    with answers_path.open("w", encoding="utf-8") as f:
        for answer in answers:
            f.write(json.dumps(answer, ensure_ascii=False) + "\n")

    return task_dir, answers_path, len(records)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("rcaeval_data"))
    parser.add_argument("--out", type=Path, default=Path("agent_tasks"))
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    task_dir, answers_path, count = prepare(args.data_root, args.out, args.force)
    print(f"Prepared {count} blinded cases")
    print(f"Task view:    {task_dir}")
    print(f"Answers file: {answers_path}  (KEEP THIS AWAY FROM THE AGENT)")
    print("No CSV expansion was performed; telemetry remains in Parquet format.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
