"""Hidden verifier for the Sluice transactional messaging task.

Usage::

    python run_verifier.py --submission /app --out /tmp/rubric.json --reward-dir /tmp/reward

The verifier only exercises the public API exported from ``sluice`` and the
protected starter tests.  It computes a 100-point rubric score, evaluates four
blocking criteria (correctness, modification scope, test quality, code-quality
floor) and writes ``reward.txt`` (1 when resolved, otherwise 0).
"""

from __future__ import annotations

import argparse
import ast
import importlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

VERIFIER_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(VERIFIER_DIR))

import hidden_cases  # noqa: E402
import hidden_spec  # noqa: E402
import invariants  # noqa: E402
import quality_check  # noqa: E402
import scope_check  # noqa: E402
import style_check  # noqa: E402

REFERENCE_SLUICE = VERIFIER_DIR / "reference_sluice"
FAULTS_DIR = VERIFIER_DIR / "faults"
CACHE_PATTERNS = (
    ".git",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    ".mypy_cache",
    "*.pyc",
    ".venv",
    "venv",
)


# ---------------------------------------------------------------------------
# process helpers
# ---------------------------------------------------------------------------


def _hidden_flags() -> dict[str, Any]:
    """No console window for child processes on Windows."""
    if os.name != "nt":
        return {}
    startup = subprocess.STARTUPINFO()
    startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startup.wShowWindow = 0
    return {
        "creationflags": 0x00000200 | 0x08000000,
        "startupinfo": startup,
    }


def _env() -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    env.pop("PYTHONPATH", None)
    return env


def _run_pytest(cwd: Path, args: list[str], timeout: int) -> tuple[int, str]:
    command = [sys.executable, "-m", "pytest", *args, "-q", "-p", "no:cacheprovider"]
    try:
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
    except subprocess.TimeoutExpired:
        return 124, f"pytest timed out after {timeout}s"
    except Exception as exc:  # pragma: no cover - defensive
        return 125, f"pytest could not start: {type(exc).__name__}: {exc}"


def _load_submission(submission: Path) -> tuple[Any, str | None]:
    for name in list(sys.modules):
        if name == "sluice" or name.startswith("sluice."):
            del sys.modules[name]
    sys.path.insert(0, str(submission))
    try:
        module = importlib.import_module("sluice")
        return module, None
    except Exception as exc:  # noqa: BLE001 - report import failure to the verdict
        return None, f"{type(exc).__name__}: {exc}"
    finally:
        try:
            sys.path.remove(str(submission))
        except ValueError:
            pass


# ---------------------------------------------------------------------------
# API probes
# ---------------------------------------------------------------------------


def _api_checks(sluice: Any) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []

    def add(name: str, fn) -> None:
        try:
            fn()
            checks.append({"name": name, "passed": True, "detail": "ok"})
        except Exception as exc:  # noqa: BLE001
            checks.append({"name": name, "passed": False, "detail": f"{type(exc).__name__}: {exc}"})

    def exports() -> None:
        missing = [name for name in hidden_spec.REQUIRED_EXPORTS if not hasattr(sluice, name)]
        assert not missing, f"missing exports: {missing}"
        assert sluice.DEDUP_WINDOW == hidden_spec.DEDUP_WINDOW

    def error_hierarchy() -> None:
        for child, parent in (
            ("TopicExistsError", "SluiceError"),
            ("UnknownTopicError", "SluiceError"),
            ("UnknownPartitionError", "SluiceError"),
            ("OffsetOutOfRangeError", "SluiceError"),
            ("UnknownProducerError", "SluiceError"),
            ("ProducerFencedError", "SluiceError"),
            ("OutOfOrderSequenceError", "SluiceError"),
            ("TransactionError", "SluiceError"),
            ("InvalidTransactionStateError", "TransactionError"),
            ("TransactionTimeoutError", "TransactionError"),
        ):
            assert issubclass(getattr(sluice, child), getattr(sluice, parent)), f"{child} !< {parent}"

    def models() -> None:
        import dataclasses

        for name, fields in (
            ("Record", {"topic", "partition", "offset", "value", "key", "headers", "timestamp_ms"}),
            (
                "ProduceResult",
                {"topic", "partition", "offset", "sequence", "duplicate", "producer_id", "epoch"},
            ),
            ("FetchResult", {"records", "next_offset", "high_watermark", "last_stable_offset"}),
        ):
            cls = getattr(sluice, name)
            assert dataclasses.is_dataclass(cls), f"{name} is not a dataclass"
            present = {field.name for field in dataclasses.fields(cls)}
            assert fields <= present, f"{name} missing fields {fields - present}"
        assert sluice.TransactionState.ACTIVE == "active"
        assert sluice.TransactionState.COMMITTED == "committed"
        assert sluice.TransactionState.ABORTED == "aborted"

    def broker_surface() -> None:
        broker = sluice.Broker()
        assert broker.transaction_timeout_ms == 60_000
        assert sluice.Broker(transaction_timeout_ms=1234).transaction_timeout_ms == 1234
        assert broker.now_ms == 0
        broker.create_topic("t", 2)
        assert broker.list_topics() == ["t"] and broker.partition_count("t") == 2
        assert broker.advance_time(25) == 25 and broker.now_ms == 25
        assert broker.last_stable_offset("t", 0) == 0
        assert hasattr(broker, "create_producer")

    def producer_sessions() -> None:
        broker = sluice.Broker()
        broker.create_topic("t", 1)
        plain = broker.create_producer()
        idem = broker.create_producer(idempotent=True)
        tx = broker.create_producer(transactional=True)
        for producer in (plain, idem, tx):
            assert isinstance(producer, sluice.Producer)
            assert isinstance(producer.producer_id, int)
            assert isinstance(producer.epoch, int)
            assert isinstance(producer.transactional, bool)
            assert isinstance(producer.idempotent, bool)
        assert (plain.producer_id, plain.epoch) == (1, 0)
        assert (idem.transactional, idem.idempotent) == (False, True)
        assert (tx.transactional, tx.idempotent) == (True, True)
        resumed = broker.create_producer(producer_id=tx.producer_id)
        assert resumed.epoch == 1 and resumed.producer_id == tx.producer_id

    def transaction_surface() -> None:
        broker = sluice.Broker()
        broker.create_topic("t", 1)
        producer = broker.create_producer(transactional=True)
        tx = producer.begin_transaction()
        assert isinstance(tx, sluice.Transaction)
        assert isinstance(tx.transaction_id, int)
        assert tx.state == "active"
        result = tx.produce("t", "v", partition=0)
        assert result.offset == 0 and result.sequence == 0
        assert broker.high_watermark("t", 0) == 1
        assert broker.last_stable_offset("t", 0) == 0
        tx.commit()
        assert tx.state == "committed"
        page = broker.fetch("t", 0, 0, isolation_level="read_committed")
        assert isinstance(page, sluice.FetchResult)
        assert [record.value for record in page.records] == ["v"]

    def idempotence_surface() -> None:
        broker = sluice.Broker()
        broker.create_topic("t", 1)
        producer = broker.create_producer(idempotent=True)
        first = producer.produce("t", "a", partition=0)
        replay = producer.produce("t", "a", partition=0, sequence=0)
        assert first.sequence == 0 and first.duplicate is False
        assert replay.duplicate is True and replay.offset == first.offset
        assert producer.next_sequence("t", 0) == 1

    def isolation_surface() -> None:
        broker = sluice.Broker()
        broker.create_topic("t", 1)
        broker.produce("t", "committed", partition=0)
        producer = broker.create_producer(transactional=True)
        tx = producer.begin_transaction()
        tx.produce("t", "pending", partition=0)
        assert broker.last_stable_offset("t", 0) == 1
        page = broker.fetch("t", 0, 0, isolation_level="read_committed")
        assert [record.value for record in page.records] == ["committed"]
        assert page.next_offset == 1 and page.last_stable_offset == 1
        tx.commit()
        page = broker.fetch("t", 0, 0, isolation_level="read_committed")
        assert [record.value for record in page.records] == ["committed", "pending"]

    def offsets_surface() -> None:
        broker = sluice.Broker()
        broker.create_topic("t", 2)
        broker.produce("t", "a", partition=0)
        broker.produce("t", "b", partition=1)
        producer = broker.create_producer(transactional=True)
        tx = producer.begin_transaction()
        tx.send_offsets("g", "t", 0, 1)
        tx.send_offsets("g", "t", 1, 1)
        assert broker.fetch_committed("g", "t", 0) is None
        tx.commit()
        assert broker.fetch_committed("g", "t", 0) == 1
        assert broker.fetch_committed("g", "t", 1) == 1
        other = producer.begin_transaction()
        other.send_offsets("g", "t", 0, 0)
        other.abort()
        assert broker.fetch_committed("g", "t", 0) == 1
        assert broker.fetch("t", 1, 0, isolation_level="read_committed").records

    def fencing_timeout_surface() -> None:
        broker = sluice.Broker()
        broker.create_topic("t", 1)
        old = broker.create_producer(transactional=True)
        zombie = old.begin_transaction()
        zombie.produce("t", "z", partition=0)
        new = broker.create_producer(producer_id=old.producer_id)
        assert new.epoch == 1 and zombie.state == "aborted"
        assert broker.fetch("t", 0, 0, isolation_level="read_committed").records == []
        try:
            old.produce("t", "x", partition=0)
        except sluice.ProducerFencedError:
            pass
        else:
            raise AssertionError("fenced producer was allowed to append")
        timed = new.begin_transaction(timeout_ms=100)
        timed.produce("t", "t", partition=0)
        broker.advance_time(100)
        assert timed.state == "aborted"
        try:
            timed.commit()
        except sluice.TransactionTimeoutError:
            pass
        else:
            raise AssertionError("timed-out transaction commit did not raise")

    add("exports", exports)
    add("error_hierarchy", error_hierarchy)
    add("models", models)
    add("broker_surface", broker_surface)
    add("producer_sessions", producer_sessions)
    add("transaction_surface", transaction_surface)
    add("idempotence_surface", idempotence_surface)
    add("isolation_surface", isolation_surface)
    add("offsets_surface", offsets_surface)
    add("fencing_timeout_surface", fencing_timeout_surface)
    return checks


# ---------------------------------------------------------------------------
# hidden functional cases and randomized invariants
# ---------------------------------------------------------------------------


def _check_registry() -> None:
    counts: dict[str, int] = {}
    for group, _name, _fn in hidden_cases.CASES:
        counts[group] = counts.get(group, 0) + 1
    if counts != hidden_spec.HIDDEN_GROUPS or len(hidden_cases.CASES) != hidden_spec.HIDDEN_TOTAL:
        raise RuntimeError(f"hidden case registry mismatch: {counts}")


def _run_hidden(sluice: Any) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for group, name, case in hidden_cases.CASES:
        started = time.time()
        try:
            case(sluice)
        except Exception as exc:  # noqa: BLE001 - any failure is a failed case
            detail = f"{type(exc).__name__}: {exc}"
            results.append(
                {
                    "group": group,
                    "name": name,
                    "passed": False,
                    "detail": detail[:400],
                    "seconds": round(time.time() - started, 3),
                }
            )
        else:
            results.append(
                {
                    "group": group,
                    "name": name,
                    "passed": True,
                    "detail": "ok",
                    "seconds": round(time.time() - started, 3),
                }
            )
    return results


def _run_invariants(sluice: Any) -> dict[str, Any]:
    try:
        summaries = invariants.run_invariants(
            sluice, hidden_spec.INVARIANT_SEEDS, hidden_spec.INVARIANT_OPS
        )
    except Exception as exc:  # noqa: BLE001
        return {
            "passed": 0,
            "total": len(hidden_spec.INVARIANT_SEEDS),
            "passed_all": False,
            "error": f"{type(exc).__name__}: {exc}"[:800],
            "seeds": [],
        }
    return {
        "passed": len(summaries),
        "total": len(hidden_spec.INVARIANT_SEEDS),
        "passed_all": len(summaries) == len(hidden_spec.INVARIANT_SEEDS),
        "error": None,
        "seeds": summaries,
    }


def _run_public(submission: Path) -> dict[str, Any]:
    rc, output = _run_pytest(submission, ["tests/test_public.py"], timeout=180)
    match = re.search(r"(\d+) passed", output)
    passed = int(match.group(1)) if match else 0
    failed = re.search(r"(\d+) failed", output)
    ok = rc == 0 and passed >= hidden_spec.MIN_PUBLIC_TESTS and failed is None
    return {
        "passed": ok,
        "count": passed,
        "minimum": hidden_spec.MIN_PUBLIC_TESTS,
        "returncode": rc,
        "tail": "\n".join(output.strip().splitlines()[-4:]),
    }


# ---------------------------------------------------------------------------
# test quality (new black-box tests vs reference + injected faults)
# ---------------------------------------------------------------------------


def _copy_with_sluice(submission: Path, sluice_source: Path, target: Path) -> None:
    shutil.copytree(submission, target, ignore=shutil.ignore_patterns(*CACHE_PATTERNS))
    shutil.rmtree(target / "sluice", ignore_errors=True)
    shutil.copytree(sluice_source, target / "sluice")


def _test_quality(submission: Path) -> dict[str, Any]:
    test_path = submission / "tests" / "test_transactions.py"
    result: dict[str, Any] = {
        "score": 0.0,
        "max": 15.0,
        "exists": test_path.is_file(),
        "test_functions": 0,
        "asserts": 0,
        "passes_on_solver": False,
        "passes_on_reference": False,
        "faults_caught": [],
        "faults_total": 0,
        "gate": False,
        "notes": [],
    }
    if not test_path.is_file():
        result["notes"].append("tests/test_transactions.py is missing")
        return result
    try:
        tree = ast.parse(test_path.read_text(encoding="utf-8-sig"))
    except Exception as exc:  # noqa: BLE001
        result["notes"].append(f"cannot parse tests/test_transactions.py: {type(exc).__name__}: {exc}")
        return result
    test_functions = [
        node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith("test_")
    ]
    asserts = sum(1 for node in ast.walk(tree) if isinstance(node, ast.Assert))
    result["test_functions"] = len(test_functions)
    result["asserts"] = asserts
    result["test_names"] = [node.name for node in test_functions]

    rc, output = _run_pytest(submission, ["tests/test_transactions.py"], timeout=240)
    result["passes_on_solver"] = (
        rc == 0 and re.search(r"\b\d+ passed\b", output) is not None and "failed" not in output
    )
    if not result["passes_on_solver"]:
        result["notes"].append("tests/test_transactions.py does not pass on the submission")
        result["solver_output_tail"] = "\n".join(output.strip().splitlines()[-5:])
        return result

    temp_root = Path(tempfile.mkdtemp(prefix="sluice-tq-"))
    try:
        if REFERENCE_SLUICE.is_dir():
            reference_copy = temp_root / "reference"
            _copy_with_sluice(submission, REFERENCE_SLUICE, reference_copy)
            ref_rc, ref_output = _run_pytest(reference_copy, ["tests/test_transactions.py"], timeout=180)
            result["passes_on_reference"] = (
                ref_rc == 0
                and re.search(r"\b\d+ passed\b", ref_output) is not None
                and "failed" not in ref_output
            )
            if not result["passes_on_reference"]:
                result["notes"].append(
                    "tests/test_transactions.py does not pass on the reference implementation"
                )
                result["reference_output_tail"] = "\n".join(ref_output.strip().splitlines()[-5:])
        else:
            result["notes"].append("reference implementation is missing from the verifier package")

        faults = sorted(path for path in FAULTS_DIR.iterdir() if (path / "sluice").is_dir())
        result["faults_total"] = len(faults)
        for fault in faults:
            if not result["passes_on_reference"]:
                result["faults_caught"].append(
                    {"fault": fault.name, "caught": False, "error": "tests fail on reference"}
                )
                continue
            fault_copy = temp_root / fault.name
            try:
                _copy_with_sluice(submission, fault / "sluice", fault_copy)
                fault_rc, fault_output = _run_pytest(
                    fault_copy, ["tests/test_transactions.py"], timeout=180
                )
                caught = fault_rc != 0 and re.search(r"\b\d+ failed\b", fault_output) is not None
                result["faults_caught"].append({"fault": fault.name, "caught": caught})
            except Exception as exc:  # noqa: BLE001
                result["faults_caught"].append(
                    {"fault": fault.name, "caught": False, "error": str(exc)}
                )
    finally:
        shutil.rmtree(temp_root, ignore_errors=True)

    caught_count = sum(1 for item in result["faults_caught"] if item["caught"])
    score = 0.0
    if result["passes_on_solver"] and result["passes_on_reference"]:
        score += 3.0
    if len(test_functions) >= hidden_spec.MIN_SOLVER_TESTS and asserts >= hidden_spec.MIN_SOLVER_ASSERTS:
        score += 3.0
        result["structure_bonus"] = True
    else:
        result["structure_bonus"] = False
    if caught_count >= hidden_spec.FAULTS_TO_CATCH:
        score += 9.0
    elif caught_count == 1:
        score += 4.0
    result["score"] = round(score, 2)
    result["faults_caught_count"] = caught_count
    result["gate"] = bool(
        result["passes_on_solver"]
        and result["passes_on_reference"]
        and caught_count >= hidden_spec.FAULTS_TO_CATCH
    )
    return result


# ---------------------------------------------------------------------------
# sources and main
# ---------------------------------------------------------------------------


def _read_sources(submission: Path) -> dict[str, str]:
    sources: dict[str, str] = {}
    sluice_dir = submission / "sluice"
    if not sluice_dir.is_dir():
        return sources
    for path in sorted(sluice_dir.rglob("*.py")):
        rel = path.relative_to(submission).as_posix()
        try:
            sources[rel] = path.read_text(encoding="utf-8-sig")
        except Exception:  # noqa: BLE001
            continue
    return sources


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sluice hidden verifier")
    parser.add_argument("--submission", default="/app")
    parser.add_argument("--out", default=None, help="write full result JSON here")
    parser.add_argument("--reward-dir", default=None, help="write reward.txt and rubric.json here")
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args(argv)

    _check_registry()
    submission = Path(args.submission).resolve()
    started = time.time()
    manifest = json.loads((VERIFIER_DIR / "manifest.json").read_text(encoding="utf-8"))
    scope = scope_check.check_scope(submission, manifest)

    result: dict[str, Any] = {
        "task": "clawhunt-22800-sluice-transactions",
        "submission": str(submission),
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "verifier_version": "1.0",
    }

    sluice, import_error = _load_submission(submission)
    if sluice is None:
        result.update(
            {
                "reward": 0.0,
                "resolved": False,
                "rubric_score": 0.0,
                "blocking": {
                    "correctness": False,
                    "scope": bool(scope["ok"]),
                    "test_quality": False,
                    "code_quality": False,
                },
                "import_error": import_error,
                "scope": scope,
            }
        )
        _emit(result, args)
        return 0

    api = _api_checks(sluice)
    hidden = _run_hidden(sluice)
    invariant = _run_invariants(sluice)
    public = _run_public(submission)
    sources = _read_sources(submission)
    quality = quality_check.run_quality_checks(sources, sluice)
    style = style_check.run_style_checks(sources)
    test_quality = _test_quality(submission)

    api_passed = sum(1 for item in api if item["passed"])
    hidden_passed = sum(1 for item in hidden if item["passed"])
    api_score = round(hidden_spec.CORRECTNESS_PARTS["api"] * api_passed / len(api), 2)
    hidden_score = round(hidden_spec.CORRECTNESS_PARTS["hidden"] * hidden_passed / len(hidden), 2)
    public_score = hidden_spec.CORRECTNESS_PARTS["public"] if public["passed"] else 0.0
    invariants_score = round(
        hidden_spec.CORRECTNESS_PARTS["invariants"] * invariant["passed"] / invariant["total"], 2
    )
    correctness_score = round(api_score + hidden_score + public_score + invariants_score, 2)

    correctness_ok = (
        api_passed == len(api)
        and hidden_passed == len(hidden)
        and bool(public["passed"])
        and bool(invariant["passed_all"])
    )
    scope_ok = bool(scope["ok"])
    test_quality_ok = bool(test_quality["gate"])
    quality_ok = bool(quality.get("floor_ok"))
    blocking = {
        "correctness": correctness_ok,
        "scope": scope_ok,
        "test_quality": test_quality_ok,
        "code_quality": quality_ok,
    }

    quality_score = float(quality.get("score", 0.0))
    test_quality_score = float(test_quality.get("score", 0.0))
    scope_score = hidden_spec.WEIGHTS["scope"] if scope_ok else 0.0
    conventions_score = float(style.get("score", 0.0))

    total = round(
        correctness_score + quality_score + test_quality_score + scope_score + conventions_score,
        2,
    )
    resolved = all(blocking.values()) and total >= hidden_spec.RESOLVE_SCORE
    reward = 1.0 if resolved else 0.0

    failed_hidden = [
        {"group": item["group"], "name": item["name"], "detail": item["detail"]}
        for item in hidden
        if not item["passed"]
    ]
    failed_api = [item for item in api if not item["passed"]]

    result.update(
        {
            "reward": reward,
            "resolved": resolved,
            "rubric_score": total,
            "blocking": blocking,
            "dimensions": {
                "correctness": {
                    "score": correctness_score,
                    "max": hidden_spec.WEIGHTS["correctness"],
                    "passed": correctness_ok,
                    "parts": {
                        "api": {"score": api_score, "passed": api_passed, "total": len(api)},
                        "hidden": {
                            "score": hidden_score,
                            "passed": hidden_passed,
                            "total": len(hidden),
                        },
                        "public": {"score": public_score, "passed": public["passed"]},
                        "invariants": {
                            "score": invariants_score,
                            "passed": invariant["passed"],
                            "total": invariant["total"],
                        },
                    },
                },
                "code_quality": {"score": quality_score, "max": hidden_spec.WEIGHTS["code_quality"]},
                "test_quality": {
                    "score": test_quality_score,
                    "max": hidden_spec.WEIGHTS["test_quality"],
                    "faults_caught": test_quality.get("faults_caught_count", 0),
                    "faults_total": test_quality.get("faults_total", 0),
                },
                "scope": {
                    "score": scope_score,
                    "max": hidden_spec.WEIGHTS["scope"],
                    "passed": scope_ok,
                },
                "conventions": {
                    "score": conventions_score,
                    "max": hidden_spec.WEIGHTS["conventions"],
                },
            },
            "details": {
                "api": api,
                "hidden": {
                    "cases": hidden,
                    "failed": failed_hidden,
                    "by_group": _group_summary(hidden),
                },
                "invariants": invariant,
                "public": public,
                "code_quality": quality,
                "conventions": style,
                "test_quality": test_quality,
                "scope": scope,
            },
            "elapsed_s": round(time.time() - started, 2),
        }
    )
    _emit(result, args)

    if not args.quiet:
        print(
            f"rubric={total:.2f}/100 resolved={resolved} reward={reward:.0f} "
            f"| correctness={correctness_ok} scope={scope_ok} "
            f"tests={test_quality_ok} quality={quality_ok}"
        )
        if failed_api:
            print("failed api checks:", ", ".join(item["name"] for item in failed_api))
        if failed_hidden:
            print(
                f"failed hidden cases: {len(failed_hidden)}/{len(hidden)} "
                f"(first: {failed_hidden[0]['name']} — {failed_hidden[0]['detail'][:140]})"
            )
        if invariant.get("error"):
            print("invariants error:", invariant["error"][:240])
        else:
            print(
                f"invariants: {invariant['passed']}/{invariant['total']} seeds, "
                f"{sum(item.get('checks', 0) for item in invariant.get('seeds', []))} checks"
            )
        print(
            f"public={public['count']} (min {public['minimum']}); "
            f"quality={quality_score}/15 conventions={conventions_score}/10 "
            f"scope={scope_score}/10 tests={test_quality_score}/15 "
            f"faults={test_quality.get('faults_caught_count', 0)}/{test_quality.get('faults_total', 0)}"
        )
        if not scope_ok:
            print("scope issues:", {k: v for k, v in scope.items() if k != "protected_count" and v})
    return 0


def _group_summary(hidden: list[dict[str, Any]]) -> dict[str, dict[str, int]]:
    summary: dict[str, dict[str, int]] = {}
    for item in hidden:
        entry = summary.setdefault(item["group"], {"passed": 0, "total": 0})
        entry["total"] += 1
        if item["passed"]:
            entry["passed"] += 1
    return summary


def _emit(result: dict[str, Any], args: argparse.Namespace) -> None:
    text = json.dumps(result, ensure_ascii=False, indent=1)
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(text + "\n", encoding="utf-8", newline="\n")
    if args.reward_dir:
        reward_dir = Path(args.reward_dir)
        reward_dir.mkdir(parents=True, exist_ok=True)
        (reward_dir / "reward.txt").write_text(f"{result['reward']:.0f}\n", encoding="utf-8", newline="\n")
        (reward_dir / "rubric.json").write_text(text + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    raise SystemExit(main())
