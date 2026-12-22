"""Package-level acceptance tests for the SluiceMQ task deliverable (repo root).

These tests check the *deliverable* (four parts, executable rubric, strong
model trial, sources & licenses, evidence) rather than the broker itself.
Broker tests live in ``harbor/environment/workspace/tests/`` (public) and
``harbor/solution/tests/test_transactions.py`` (reference regression suite).
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HARBOR = ROOT / "harbor"
STARTER = HARBOR / "environment" / "workspace"
SOLUTION = HARBOR / "solution"
VERIFIER = HARBOR / "tests" / "verifier"
EVIDENCE = ROOT / "evidence"
TRIAL = EVIDENCE / "model_trial"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8-sig")


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _verifier_module(name: str):
    spec = importlib.util.spec_from_file_location(f"sluice_verifier_{name}", VERIFIER / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_four_parts_present() -> None:
    """Acceptance 1: task, environment, reference solution, rubric and blocking criteria."""
    required = [
        # task / instruction
        ROOT / "TASK.md",
        HARBOR / "instruction.md",
        HARBOR / "task.toml",
        # environment + starter workspace
        HARBOR / "environment" / "Dockerfile",
        STARTER / "sluice" / "broker.py",
        STARTER / "sluice" / "transaction.py",
        STARTER / "sluice" / "model.py",
        STARTER / "sluice" / "errors.py",
        STARTER / "sluice" / "__init__.py",
        STARTER / "tests" / "test_public.py",
        STARTER / "docs" / "SPEC.md",
        STARTER / "README.md",
        STARTER / "pyproject.toml",
        # reference solution
        SOLUTION / "solve.sh",
        SOLUTION / "sluice" / "broker.py",
        SOLUTION / "sluice" / "transaction.py",
        SOLUTION / "sluice" / "model.py",
        SOLUTION / "sluice" / "errors.py",
        SOLUTION / "sluice" / "__init__.py",
        SOLUTION / "tests" / "test_transactions.py",
        # verifier / hidden tests
        HARBOR / "tests" / "test.sh",
        VERIFIER / "run_verifier.py",
        VERIFIER / "oracle.py",
        VERIFIER / "hidden_cases.py",
        VERIFIER / "hidden_spec.py",
        VERIFIER / "invariants.py",
        VERIFIER / "manifest.json",
        VERIFIER / "quality_check.py",
        VERIFIER / "style_check.py",
        VERIFIER / "scope_check.py",
        VERIFIER / "reference_sluice" / "broker.py",
        # rubric / blocking / governance
        ROOT / "RUBRIC.md",
        ROOT / "BLOCKING_CRITERIA.md",
        ROOT / "SOURCES_AND_LICENSES.md",
        ROOT / "MODEL_TRIAL.md",
        ROOT / "README.md",
        ROOT / "LICENSE",
        ROOT / "LICENSE-DOCS.md",
        ROOT / "identify.py",
        ROOT / "scripts" / "run_local_check.py",
        ROOT / "scripts" / "check_mutants.py",
        ROOT / "scripts" / "make_faults.py",
        ROOT / "scripts" / "make_manifest.py",
        ROOT / "scripts" / "make_evidence_manifest.py",
        ROOT / "scripts" / "make_sha256sums.py",
    ]
    missing = [str(path.relative_to(ROOT)) for path in required if not path.is_file()]
    assert not missing, f"missing deliverable files: {missing}"
    faults = sorted(path.name for path in (VERIFIER / "faults").iterdir() if (path / "sluice").is_dir())
    assert faults == ["fault_abort_applies_offsets", "fault_aborted_visible", "fault_lso_not_blocking"]
    assert _read(ROOT / "TASK.md") == _read(HARBOR / "instruction.md")
    assert not (STARTER / "tests" / "test_transactions.py").exists()


def test_harbor_task_definition() -> None:
    """Harbor schema 1.4 layout: instruction, task.toml, environment, solution, tests."""
    config = tomllib.loads(_read(HARBOR / "task.toml"))
    assert config["schema_version"] == "1.4"
    assert "/" in config["task"]["name"]
    assert config["metadata"]["task_id"] == "clawhunt-22800"
    assert config["environment"]["workdir"] == "/app"
    assert config["environment"]["network_mode"] == "no-network"
    assert config["verifier"]["timeout_sec"] >= 600
    assert config["agent"]["timeout_sec"] >= 1800

    dockerfile = _read(HARBOR / "environment" / "Dockerfile")
    assert "COPY workspace/ /app/" in dockerfile
    assert "pytest==" in dockerfile and "ruff==" in dockerfile

    test_sh = _read(HARBOR / "tests" / "test.sh")
    assert "run_verifier.py" in test_sh and "/logs/verifier" in test_sh and "reward.txt" in test_sh
    assert "PYTHONHASHSEED=0" in test_sh

    solve_sh = _read(SOLUTION / "solve.sh")
    assert "test_transactions.py" in solve_sh and "/app" in solve_sh and "sluice" in solve_sh

    instruction = _read(HARBOR / "instruction.md")
    for keyword in (
        "transactional",
        "read_committed",
        "last stable offset",
        "fence",
        "tests/test_transactions.py",
        "38 hidden",
        "85/100",
        "Do not** change",
    ):
        assert keyword in instruction, f"instruction.md is missing {keyword!r}"


def test_manifest_matches_starter() -> None:
    """BC-2: protected files are exactly what the manifest records."""
    manifest = json.loads(_read(VERIFIER / "manifest.json"))
    protected = manifest["protected"]
    assert len(protected) == 5
    assert set(protected) == {".gitignore", "README.md", "pyproject.toml", "docs/SPEC.md", "tests/test_public.py"}
    for rel, digest in protected.items():
        assert _sha256(STARTER / rel) == digest, f"starter {rel} does not match manifest"
    assert not any(rel.startswith("sluice/") for rel in protected)
    assert "tests/test_transactions.py" not in protected
    assert manifest["allowed"] == ["sluice/**", "tests/test_transactions.py"]
    assert manifest["instruction_sha256"] == _sha256(HARBOR / "instruction.md")
    # the reference solution must satisfy the scope gate itself
    for rel, digest in protected.items():
        assert _sha256(SOLUTION / ".." / "environment" / "workspace" / rel) == digest


def test_rubric_executable_and_covers_dimensions() -> None:
    """Acceptance 2: rubric covers code quality, test quality, scope and conventions."""
    rubric = _read(ROOT / "RUBRIC.md")
    for required in ("功能正确性", "代码质量", "测试质量", "修改范围", "代码规范", "BC-1", "BC-2", "BC-3", "BC-4"):
        assert required in rubric, f"RUBRIC.md misses {required}"
    for code_file in ("quality_check.py", "style_check.py", "scope_check.py", "run_verifier.py"):
        assert (VERIFIER / code_file).is_file()
    spec = _read(VERIFIER / "hidden_spec.py")
    for constant in (
        "RESOLVE_SCORE = 85.0",
        "DEDUP_WINDOW = 5",
        "FAULTS_TO_CATCH = 2",
        "HIDDEN_TOTAL = sum(HIDDEN_GROUPS.values())",
        "INVARIANT_SEEDS = (22800, 13787, 55301)",
    ):
        assert constant in spec, f"hidden_spec.py misses {constant}"

    hidden_spec = _verifier_module("hidden_spec")
    hidden_cases = _verifier_module("hidden_cases")
    assert hidden_spec.HIDDEN_TOTAL == 38
    assert len(hidden_cases.CASES) == 38
    groups: dict[str, int] = {}
    for group, _name, _fn in hidden_cases.CASES:
        groups[group] = groups.get(group, 0) + 1
    assert groups == hidden_spec.HIDDEN_GROUPS
    for _group, name, _fn in hidden_cases.CASES:
        assert f"`{name}`" in rubric, f"RUBRIC.md does not list hidden case {name}"

    blocking = _read(ROOT / "BLOCKING_CRITERIA.md")
    for required in ("BC-1", "BC-2", "BC-3", "BC-4", "85", "38/38", "3/3", "≥2 个"):
        assert required in blocking, f"BLOCKING_CRITERIA.md misses {required!r}"
    assert "fault_aborted_visible" in blocking and "fault_lso_not_blocking" in blocking
    assert "fault_abort_applies_offsets" in blocking


def test_sources_license_and_originality() -> None:
    """Acceptance 4: traceable sources, licenses covering training/eval/modify."""
    sources = _read(ROOT / "SOURCES_AND_LICENSES.md")
    for required in ("原创", "MIT", "CC BY 4.0", "CC0", "训练", "评测", "改写", "无真实", "Harbor", "identify.py"):
        assert required in sources, f"SOURCES_AND_LICENSES.md misses {required!r}"
    assert _read(ROOT / "LICENSE").startswith("MIT License")
    assert "CC BY 4.0" in _read(ROOT / "LICENSE-DOCS.md")
    completed = subprocess.run(
        [sys.executable, "identify.py", "--check"],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=180,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "no substantive overlap" in completed.stdout
    assert "substantive: 0" in completed.stdout
    fingerprint = subprocess.run(
        [sys.executable, "identify.py"],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=60,
    )
    assert fingerprint.returncode == 0
    assert "content_fingerprint_sha256:" in fingerprint.stdout


def test_model_trial_artifacts_and_scores() -> None:
    """Acceptance 3: at least one strong-model trial with output and scoring."""
    for rel in (
        "README.md",
        "prompt.md",
        "report.md",
        "provenance.txt",
        "model_meta.json",
        "verifier_result.json",
        "verifier_summary.txt",
        "submission/trial.diff",
        "submission/MANIFEST.sha256",
        "submission/sluice/broker.py",
        "submission/sluice/transaction.py",
        "submission/tests/test_transactions.py",
    ):
        assert (TRIAL / rel).is_file(), f"missing model trial artifact: {rel}"
    official = json.loads(_read(TRIAL / "verifier_result.json"))
    assert official["reward"] == 1.0 and official["resolved"] is True
    assert official["rubric_score"] == 100.0
    assert official["blocking"] == {
        "correctness": True,
        "scope": True,
        "test_quality": True,
        "code_quality": True,
    }
    assert official["dimensions"]["correctness"]["parts"]["hidden"]["passed"] == 38
    assert official["dimensions"]["correctness"]["parts"]["hidden"]["total"] == 38
    assert official["dimensions"]["correctness"]["parts"]["invariants"]["passed"] == 3
    assert official["dimensions"]["test_quality"]["faults_caught"] == 3
    assert official["details"]["test_quality"]["test_functions"] == 29
    assert official["details"]["test_quality"]["asserts"] == 288
    assert official["details"]["scope"]["changed"] == [] and official["details"]["scope"]["extra"] == []
    diff = _read(TRIAL / "submission" / "trial.diff")
    headers = sorted(line for line in diff.splitlines() if line.startswith("diff --git "))
    assert headers == [
        "diff --git a/sluice/broker.py b/sluice/broker.py",
        "diff --git a/sluice/transaction.py b/sluice/transaction.py",
        "diff --git a/tests/test_transactions.py b/tests/test_transactions.py",
    ]
    assert not any("pyproject.toml" in line or "docs/SPEC.md" in line for line in headers)
    assert _read(TRIAL / "prompt.md") == _read(ROOT / "TASK.md")
    assert "DeepSeek V4.1 Flash" in _read(TRIAL / "README.md")
    assert "DeepSeek V4.1 Flash" in _read(ROOT / "MODEL_TRIAL.md")
    meta = json.loads(_read(TRIAL / "model_meta.json"))
    assert meta["model_id"] == "deepseek-v4.1-flash-agent"
    assert meta["verifier"]["rubric_score"] == 100.0
    assert _read(TRIAL / "reward" / "reward.txt").strip() == "1"
    # the trial submission manifest matches the collected files
    for line in _read(TRIAL / "submission" / "MANIFEST.sha256").strip().splitlines():
        digest, rel = line.split("  ", 1)
        assert _sha256(TRIAL / "submission" / rel) == digest, f"trial manifest mismatch: {rel}"


def test_evidence_and_verdicts() -> None:
    """The recorded evidence matches the thresholds and the reference/baseline verdicts."""
    reference = json.loads(_read(EVIDENCE / "verifier_reference.json"))
    assert reference["rubric_score"] == 100.0
    assert reference["resolved"] is True and reference["reward"] == 1.0
    assert reference["blocking"] == {
        "correctness": True,
        "scope": True,
        "test_quality": True,
        "code_quality": True,
    }
    assert reference["details"]["hidden"]["failed"] == []
    assert reference["details"]["test_quality"]["faults_total"] == 3
    assert reference["details"]["test_quality"]["faults_caught_count"] == 3
    assert reference["details"]["test_quality"]["test_functions"] >= 6
    assert reference["details"]["invariants"]["passed_all"] is True
    assert _read(EVIDENCE / "reward_reference" / "reward.txt").strip() == "1"

    baseline = json.loads(_read(EVIDENCE / "verifier_baseline.json"))
    assert baseline["resolved"] is False and baseline["reward"] == 0.0
    assert baseline["blocking"] == {
        "correctness": False,
        "scope": True,
        "test_quality": False,
        "code_quality": True,
    }
    assert baseline["rubric_score"] == 42.0
    assert baseline["dimensions"]["correctness"]["parts"]["hidden"]["passed"] == 0
    assert baseline["dimensions"]["correctness"]["parts"]["hidden"]["total"] == 38
    assert _read(EVIDENCE / "reward_baseline" / "reward.txt").strip() == "0"

    scope = json.loads(_read(EVIDENCE / "verifier_scope_violation.json"))
    assert scope["resolved"] is False and scope["rubric_score"] == 90.0
    assert scope["blocking"]["scope"] is False
    assert scope["details"]["scope"]["changed"] == ["pyproject.toml"]

    weak = json.loads(_read(EVIDENCE / "verifier_weak_tests.json"))
    assert weak["resolved"] is False and weak["rubric_score"] == 91.0
    assert weak["blocking"]["test_quality"] is False
    assert weak["details"]["test_quality"]["faults_caught_count"] == 0
    assert weak["details"]["test_quality"]["passes_on_reference"] is True

    fault = json.loads(_read(EVIDENCE / "verifier_fault_lso.json"))
    assert fault["resolved"] is False and fault["blocking"]["correctness"] is False
    assert fault["rubric_score"] == 69.79
    assert len(fault["details"]["hidden"]["failed"]) == 10

    nodoc = json.loads(_read(EVIDENCE / "verifier_missing_docstring.json"))
    assert nodoc["resolved"] is False and nodoc["rubric_score"] == 97.0
    assert nodoc["blocking"]["code_quality"] is False
    doc_check = [c for c in nodoc["details"]["code_quality"]["checks"] if c["id"] == "api_docs"][0]
    assert doc_check["passed"] is False

    tests_txt = _read(EVIDENCE / "tests.txt")
    assert "39 passed" in tests_txt and "26 passed" in tests_txt and "65 passed" in tests_txt
    assert "All checks passed!" in tests_txt
    mutants = _read(EVIDENCE / "mutants.txt")
    assert mutants.count("caught=YES") == 3
    assert "caught 3/3" in mutants
    assert (EVIDENCE / "INDEX.md").is_file()
    assert (EVIDENCE / "MANIFEST.sha256").is_file()
    for line in _read(EVIDENCE / "MANIFEST.sha256").strip().splitlines():
        digest, rel = line.split("  ", 1)
        target = EVIDENCE / rel
        assert target.is_file(), f"evidence manifest lists missing file: {rel}"
        assert _sha256(target) == digest, f"evidence manifest mismatch: {rel}"
    assert (ROOT / "SHA256SUMS").is_file()
