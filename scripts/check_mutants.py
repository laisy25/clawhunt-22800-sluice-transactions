#!/usr/bin/env python
"""Run the reference regression tests against the three injected faults.

Expected: the reference tests pass on the reference implementation and catch
all three faults (pytest exits non-zero with at least one failed test).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STARTER = ROOT / "harbor" / "environment" / "workspace"
SOLUTION = ROOT / "harbor" / "solution"
FAULTS_DIR = ROOT / "harbor" / "tests" / "verifier" / "faults"
IGNORE = shutil.ignore_patterns("__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache", "*.pyc")


def hidden_flags():
    if os.name != "nt":
        return {}
    startup = subprocess.STARTUPINFO()
    startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startup.wShowWindow = 0
    return {"creationflags": 0x00000200 | 0x08000000, "startupinfo": startup}


def env():
    result = os.environ.copy()
    result["PYTHONDONTWRITEBYTECODE"] = "1"
    result["PYTHONIOENCODING"] = "utf-8"
    result["PYTHONUTF8"] = "1"
    result.pop("PYTHONPATH", None)
    return result


def prepare(target: Path, sluice_source: Path) -> None:
    shutil.copytree(STARTER, target, ignore=IGNORE)
    shutil.rmtree(target / "sluice", ignore_errors=True)
    shutil.copytree(sluice_source, target / "sluice")
    shutil.copy2(SOLUTION / "tests" / "test_transactions.py", target / "tests" / "test_transactions.py")


def run_tests(workspace: Path) -> tuple[int, str]:
    completed = subprocess.run(
        [sys.executable, "-m", "pytest", "tests/test_transactions.py", "-q", "-p", "no:cacheprovider"],
        cwd=str(workspace),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=180,
        env=env(),
        **hidden_flags(),
    )
    return completed.returncode, (completed.stdout or "") + (completed.stderr or "")


def main() -> int:
    temp = Path(tempfile.mkdtemp(prefix="sluice-mutants-"))
    lines: list[str] = []
    caught_total = 0
    try:
        reference_dir = temp / "reference"
        prepare(reference_dir, SOLUTION / "sluice")
        rc, output = run_tests(reference_dir)
        summary = next((line for line in reversed(output.strip().splitlines()) if "passed" in line), output.strip()[-120:])
        lines.append(f"reference implementation   : expected green  -> rc={rc} | {summary.strip()}")
        if rc != 0:
            print("\n".join(lines))
            return 1
        for fault in sorted(path for path in FAULTS_DIR.iterdir() if (path / "sluice").is_dir()):
            fault_dir = temp / fault.name
            prepare(fault_dir, fault / "sluice")
            rc, output = run_tests(fault_dir)
            caught = rc != 0 and "failed" in output
            caught_total += 1 if caught else 0
            summary = next(
                (line for line in reversed(output.strip().splitlines()) if "failed" in line or "passed" in line),
                output.strip()[-120:],
            )
            lines.append(
                f"{fault.name:<27}: caught={'YES' if caught else 'NO ':<3} -> rc={rc} | {summary.strip()}"
            )
        lines.append(f"\ncaught {caught_total}/{len(list(FAULTS_DIR.iterdir()))} injected faults")
        text = "\n".join(lines) + "\n"
        print(text)
        out = ROOT / "evidence" / "mutants.txt"
        out.parent.mkdir(exist_ok=True)
        out.write_text(text, encoding="utf-8", newline="\n")
        return 0 if caught_total == 3 else 1
    finally:
        shutil.rmtree(temp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
