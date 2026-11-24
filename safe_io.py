"""Defensive file helpers for untrusted task directories (path traversal, size limits)."""
from __future__ import annotations

import json
from pathlib import Path

MAX_JSON_BYTES = 5 * 1024 * 1024          # task.json / small JSON metadata
MAX_TABLE_BYTES = 2 * 1024 * 1024 * 1024  # logs / traces / metrics tables


def safe_join(base: Path, relative: str) -> Path:
    """Resolve ``relative`` under ``base``; reject absolute paths, '..' escapes and symlinks."""
    rel = Path(str(relative))
    if rel.is_absolute() or rel.drive:
        raise ValueError(f"Absolute path not allowed in task file reference: {relative!r}")
    candidate = base / rel
    resolved_base = base.resolve()
    resolved = candidate.resolve()
    if resolved != resolved_base and resolved_base not in resolved.parents:
        raise ValueError(f"Path escapes case directory: {relative!r}")
    if candidate.is_symlink():
        raise ValueError(f"Symlinks are not allowed: {relative!r}")
    return candidate


def check_size(path: Path, limit: int) -> Path:
    """Raise if an existing file is larger than ``limit`` bytes."""
    if path.is_file() and path.stat().st_size > limit:
        raise ValueError(f"{path.name} is {path.stat().st_size} bytes, exceeds limit {limit}")
    return path


def read_json_limited(path: Path, limit: int = MAX_JSON_BYTES):
    """Load JSON from ``path`` after enforcing a size limit."""
    return json.loads(check_size(path, limit).read_text(encoding="utf-8"))
