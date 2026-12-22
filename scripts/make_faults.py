#!/usr/bin/env python
"""Build the three injected-fault variants used by the test-quality dimension.

Each fault is a full copy of the reference ``sluice/`` package with exactly one
targeted defect that violates a rule of ``docs/SPEC.md``.  A submission's own
tests are run against these variants: they must pass on the reference and fail
on at least two of the three faults.
"""

from __future__ import annotations

import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "harbor" / "solution" / "sluice"
FAULTS_DIR = ROOT / "harbor" / "tests" / "verifier" / "faults"

FAULTS = {
    "fault_aborted_visible": [
        (
            "            if entry.state == _ABORTED:\n"
            "                pos += 1\n"
            "                continue\n",
            "            if entry.state == _ABORTED:\n"
            "                pass  # injected fault: aborted records are returned as committed\n",
        )
    ],
    "fault_lso_not_blocking": [
        (
            "        open_first = self._open_first.get((topic, partition))\n"
            "        if open_first:\n"
            "            return min(open_first.values())\n"
            "        return log.high_watermark\n",
            "        return log.high_watermark  # injected fault: open transactions are ignored\n",
        )
    ],
    "fault_abort_applies_offsets": [
        (
            "        context.staged_offsets.clear()\n",
            "        self._offsets.update(context.staged_offsets)  # injected fault: abort applies offsets\n"
            "        context.staged_offsets.clear()\n",
        )
    ],
}


def main() -> int:
    if not REFERENCE.is_dir():
        raise SystemExit(f"reference package missing: {REFERENCE}")
    for name, replacements in FAULTS.items():
        target = FAULTS_DIR / name / "sluice"
        if target.exists():
            shutil.rmtree(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(REFERENCE, target, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        for old, new in replacements:
            count = 0
            for path in sorted(target.rglob("*.py")):
                text = path.read_text(encoding="utf-8")
                if old in text:
                    count += text.count(old)
                    path.write_text(text.replace(old, new), encoding="utf-8", newline="\\n")
            if count != 1:
                raise SystemExit(f"{name}: expected exactly one replacement, found {count}")
        print(f"built {name}")
    print(f"faults written to {FAULTS_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
