#!/usr/bin/env python
"""One-command local reproduction of the Sluice task evidence.

Runs the whole validation on this machine (no Docker required):

* copies the starter workspace to a temp dir and applies ``harbor/solution``;
* runs the public + new pytest suites and ruff;
* runs the hidden verifier on the reference submission and on the unmodified
  baseline;
* runs the reference tests against the three injected faults;
* writes raw outputs under ``evidence/`` and runs the package acceptance suite.

Usage (from the repository root)::

    python scripts/run_local_check.py
    python scripts/run_local_check.py --skip-baseline
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STARTER = ROOT / "harbor" / "environment" / "workspace"
SOLUTION = ROOT / "harbor" / "solution"
VERIFIER = ROOT / "harbor" / "tests" / "verifier" / "run_verifier.py"
EVIDENCE = ROOT / "evidence"
IGNORE = shutil.ignore_patterns("__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache", "*.pyc")


def _hidden_flags() -> dict:
    if os.name != "nt":
        return {}
    startup = subprocess.STARTUPINFO()
    startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startup.wShowWindow = 0
    return {"creationflags": 0x00000200 | 0x08000000, "startupinfo": startup}


def _env() -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    env.pop("PYTHONPATH", None)
    return env


def _run(command: list[str], cwd: Path, timeout: int = 900) -> tuple[int, str]:
    completed = subprocess.run(
        command,
        cwd=str(cwd),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        env=_env(),
        **_hidden_flags(),
    )
    return completed.returncode, (completed.stdout or "") + (completed.stderr or "")


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\\n")


def _section(title: str, body: str) -> str:
    return f"===== {title} =====\n{body.rstrip()}\n"


def prepare_workspace(temp: Path, name: str, with_solution: bool) -> Path:
    target = temp / name
    shutil.copytree(STARTER, target, ignore=IGNORE)
    if with_solution:
        shutil.rmtree(target / "sluice", ignore_errors=True)
        shutil.copytree(SOLUTION / "sluice", target / "sluice")
        shutil.copy2(SOLUTION / "tests" / "test_transactions.py", target / "tests" / "test_transactions.py")
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Reproduce Sluice task evidence locally")
    parser.add_argument("--skip-baseline", action="store_true", help="skip the verifier on the unmodified baseline")
    parser.add_argument("--keep-work", action="store_true", help="keep the temporary workspace")
    args = parser.parse_args(argv)

    EVIDENCE.mkdir(exist_ok=True)
    temp = Path(tempfile.mkdtemp(prefix="sluice-local-check-"))
    print(f"temporary workspace: {temp}")
    try:
        reference = prepare_workspace(temp, "reference_workspace", with_solution=True)
        baseline = prepare_workspace(temp, "baseline_workspace", with_solution=False)

        # 1) pytest + ruff on the reference submission.
        public_rc, public_out = _run(
            [sys.executable, "-m", "pytest", "tests/test_public.py", "-q", "-p", "no:cacheprovider"], reference
        )
        new_rc, new_out = _run(
            [sys.executable, "-m", "pytest", "tests/test_transactions.py", "-q", "-p", "no:cacheprovider"], reference
        )
        all_rc, all_out = _run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"], reference)
        ruff_rc, ruff_out = _run([sys.executable, "-m", "ruff", "check", "sluice", "tests"], reference)
        tests_text = (
            "Sluice task package — reference solution test evidence\n"
            "Environment: Python %s on %s\n"
            "Workspace: fresh copy of harbor/environment/workspace + harbor/solution applied\n\n"
            % (sys.version.split()[0], sys.platform)
            + _section("python -m pytest tests/test_public.py -q", public_out)
            + _section("python -m pytest tests/test_transactions.py -q", new_out)
            + _section("python -m pytest -q  (public + reference regression)", all_out)
            + _section("python -m ruff check sluice tests", ruff_out)
            + f"exit codes: public={public_rc} reference={new_rc} all={all_rc} ruff={ruff_rc}\n"
        )
        _write(EVIDENCE / "tests.txt", tests_text)
        print(f"pytest(public) rc={public_rc}; pytest(transactions) rc={new_rc}; pytest(all) rc={all_rc}; ruff rc={ruff_rc}")

        # 2) hidden verifier on the reference submission.
        reward_dir = EVIDENCE / "reward_reference"
        if reward_dir.exists():
            shutil.rmtree(reward_dir)
        rc, out = _run(
            [
                sys.executable,
                str(VERIFIER),
                "--submission",
                str(reference),
                "--out",
                str(EVIDENCE / "verifier_reference.json"),
                "--reward-dir",
                str(reward_dir),
            ],
            ROOT,
            timeout=1200,
        )
        _write(EVIDENCE / "verifier_reference.txt", out)
        print(f"verifier(reference) rc={rc}")
        print(out.strip().splitlines()[-1] if out.strip() else "(no output)")

        # 3) hidden verifier on the unmodified baseline.
        if not args.skip_baseline:
            base_reward = EVIDENCE / "reward_baseline"
            if base_reward.exists():
                shutil.rmtree(base_reward)
            rc_b, out_b = _run(
                [
                    sys.executable,
                    str(VERIFIER),
                    "--submission",
                    str(baseline),
                    "--out",
                    str(EVIDENCE / "verifier_baseline.json"),
                    "--reward-dir",
                    str(base_reward),
                ],
                ROOT,
                timeout=1200,
            )
            _write(EVIDENCE / "verifier_baseline.txt", out_b)
            print(f"verifier(baseline) rc={rc_b}")
            print(out_b.strip().splitlines()[-1] if out_b.strip() else "(no output)")

        # 4) reference tests against the three injected faults.
        rc_m, out_m = _run([sys.executable, "scripts/check_mutants.py"], ROOT, timeout=600)
        print(f"check_mutants rc={rc_m}")
        print(out_m.strip().splitlines()[-1] if out_m.strip() else "(no output)")
        _write(EVIDENCE / "mutants.txt", out_m)

        # 5) fingerprints & dedup check.
        _rc, out_a = _run([sys.executable, "identify.py"], ROOT)
        _write(EVIDENCE / "identify.txt", out_a)
        _rc, out_b = _run([sys.executable, "identify.py", "--check"], ROOT)
        _write(EVIDENCE / "identify_check.txt", out_b)
        print("identify written to evidence/identify.txt, identify_check.txt")

        # 6) evidence manifest, then the package-level acceptance suite.
        _rc, out_m = _run([sys.executable, "scripts/make_evidence_manifest.py"], ROOT)
        print(out_m.strip() or "evidence manifest written")
        pkg_rc, pkg_out = _run(
            [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"], ROOT, timeout=600
        )
        _write(EVIDENCE / "package_tests.txt", pkg_out)
        print(f"package tests rc={pkg_rc}")
        print(pkg_out.strip().splitlines()[-1] if pkg_out.strip() else "(no output)")

        # 7) final SHA256SUMS over the whole delivery (includes package_tests.txt).
        _rc, out_s = _run([sys.executable, "scripts/make_sha256sums.py"], ROOT)
        print(out_s.strip() or "SHA256SUMS written")
        return 0
    finally:
        if args.keep_work:
            print(f"kept temporary workspace: {temp}")
        else:
            shutil.rmtree(temp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
