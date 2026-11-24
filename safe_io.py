"""Defensive file helpers for untrusted task directories (path traversal, symlinks, size limits).

Task directories (RCAEval exports, downloaded datasets) are treated as
untrusted input:

  * safe_join rejects absolute paths, drive letters, '..' escapes and symlinks
    in *any* component below the base directory (a symlinked sub-directory
    could otherwise redirect later reads);
  * read_bytes_limited / read_json_limited read at most `limit + 1` bytes from
    the opened file, so the limit holds even if the file grows between a size
    check and the read (no TOCTOU window);
  * check_size is a cheap pre-check for files handed to third-party readers
    (pandas / pyarrow) that open the path themselves.

MAX_TABLE_BYTES can be lowered with the RCA_MAX_TABLE_BYTES environment
variable on memory-constrained machines.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

MAX_JSON_BYTES = 5 * 1024 * 1024          # task.json / small JSON metadata
MAX_TABLE_BYTES = int(os.environ.get("RCA_MAX_TABLE_BYTES", 2 * 1024 * 1024 * 1024))  # logs / traces / metrics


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
    current = base
    for part in rel.parts:
        current = current / part
        if current.is_symlink():
            raise ValueError(f"Symlinks are not allowed: {relative!r}")
    return candidate


def check_size(path: Path, limit: int) -> Path:
    """Raise if an existing file is larger than ``limit`` bytes."""
    if path.is_file() and path.stat().st_size > limit:
        raise ValueError(f"{path.name} is {path.stat().st_size} bytes, exceeds limit {limit}")
    return path


def read_bytes_limited(path: Path, limit: int) -> bytes:
    """Read a file but never more than ``limit`` bytes; raise if it is larger."""
    with open(path, "rb") as f:
        data = f.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"{Path(path).name} exceeds limit {limit} bytes")
    return data


def read_json_limited(path: Path, limit: int = MAX_JSON_BYTES):
    """Load JSON from ``path`` with a hard size limit enforced during the read."""
    return json.loads(read_bytes_limited(path, limit).decode("utf-8"))
