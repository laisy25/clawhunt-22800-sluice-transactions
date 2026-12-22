#!/usr/bin/env python
"""Rebuild SHA256SUMS for the SluiceMQ (#22800) delivery.

Every tracked deliverable file is listed except SHA256SUMS itself and
generated caches.  Run from anywhere; paths are relative to the repository
root so the manifest can be checked with ``sha256sum -c SHA256SUMS``.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
IGNORE_DIRS = {".git", "__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache", ".venv", "venv"}
IGNORE_SUFFIXES = (".pyc", ".pyo")


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> int:
    lines = []
    for path in sorted(ROOT.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(ROOT)
        if any(part in IGNORE_DIRS for part in rel.parts):
            continue
        if path.suffix in IGNORE_SUFFIXES or path.name == "SHA256SUMS":
            continue
        lines.append(f"{sha256(path)}  {rel.as_posix()}")
    (ROOT / "SHA256SUMS").write_bytes(("\n".join(lines) + "\n").encode("utf-8"))
    print(f"wrote SHA256SUMS ({len(lines)} files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
