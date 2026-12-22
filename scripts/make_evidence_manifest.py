#!/usr/bin/env python
"""Rebuild evidence/MANIFEST.sha256 (all evidence files except the manifest)."""

from __future__ import annotations

import hashlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "evidence"


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> int:
    lines = []
    for path in sorted(EVIDENCE.rglob("*")):
        if not path.is_file() or path.name in {"MANIFEST.sha256", "package_tests.txt"}:
            # package_tests.txt is produced by the package acceptance run itself,
            # after this manifest is written; SHA256SUMS covers it at the end.
            continue
        rel = path.relative_to(EVIDENCE).as_posix()
        lines.append(f"{sha256(path)}  {rel}")
    target = EVIDENCE / "MANIFEST.sha256"
    target.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote {target} ({len(lines)} files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
