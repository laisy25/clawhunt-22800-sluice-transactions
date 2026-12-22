#!/usr/bin/env python
"""Rebuild the protected-file manifest for the hidden verifier.

Protected files are every starter file outside ``sluice/**`` and
``tests/test_transactions.py``.  The manifest is consumed by
``scope_check.check_scope`` (BC-2).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STARTER = ROOT / "harbor" / "environment" / "workspace"
VERIFIER = ROOT / "harbor" / "tests" / "verifier"
INSTRUCTION = ROOT / "harbor" / "instruction.md"
IGNORE_DIRS = {"__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache", ".venv", "venv"}
IGNORE_SUFFIXES = (".pyc", ".pyo")


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> int:
    protected: dict[str, str] = {}
    for path in sorted(STARTER.rglob("*")):
        if not path.is_file():
            continue
        rel_path = path.relative_to(STARTER)
        if any(part in IGNORE_DIRS for part in rel_path.parts):
            continue
        if path.suffix in IGNORE_SUFFIXES:
            continue
        rel = rel_path.as_posix()
        if rel.startswith("sluice/") or rel == "tests/test_transactions.py":
            continue
        protected[rel] = sha256(path)
    manifest = {
        "task": "clawhunt-22800-sluice-transactions",
        "allowed": ["sluice/**", "tests/test_transactions.py"],
        "protected": protected,
        "protected_count": len(protected),
        "instruction_sha256": sha256(INSTRUCTION),
    }
    target = VERIFIER / "manifest.json"
    target.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote {target} ({len(protected)} protected files)")
    for rel in protected:
        print(f"  protected: {rel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
