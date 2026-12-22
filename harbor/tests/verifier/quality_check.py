"""Executable code-quality checks for a Sluice submission (15 rubric points).

Every check is deterministic and based on AST inspection plus a few public-API
probes, so the same verdict reproduces locally and in Harbor.
"""

from __future__ import annotations

import ast
import inspect
import re
from dataclasses import dataclass
from typing import Any

CONTROL_NODES = (
    ast.If,
    ast.For,
    ast.AsyncFor,
    ast.While,
    ast.Try,
    ast.With,
    ast.AsyncWith,
    ast.Match,
)
MAX_FUNCTION_LINES = 90
MAX_MODULE_LINES = 900
MAX_NESTING = 4
DEBUG_CALLS = {"print", "breakpoint", "eval", "exec", "compile", "__import__", "input"}
TODO_RE = re.compile(r"\b(TODO|FIXME|XXX|HACK)\b")

BROKER_METHODS = (
    "create_topic",
    "list_topics",
    "partition_count",
    "produce",
    "fetch",
    "high_watermark",
    "last_stable_offset",
    "commit_offset",
    "fetch_committed",
    "create_producer",
    "advance_time",
)
PRODUCER_METHODS = ("produce", "begin_transaction", "next_sequence")
TRANSACTION_METHODS = ("produce", "send_offsets", "commit", "abort")
MODEL_CLASSES = ("Record", "ProduceResult", "FetchResult", "TransactionState")


@dataclass
class Check:
    """One weighted quality check."""

    id: str
    weight: float
    passed: bool
    detail: str


def _max_depth(node: ast.AST, depth: int = 0) -> int:
    best = depth
    for child in ast.iter_child_nodes(node):
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        next_depth = depth + 1 if isinstance(child, CONTROL_NODES) else depth
        best = max(best, _max_depth(child, next_depth))
    return best


def _is_constant_name(name: str) -> bool:
    return name == "__all__" or (name.isupper() and any(ch.isalpha() for ch in name))


def _parse_all(sources: dict[str, str]) -> tuple[dict[str, ast.Module], list[str]]:
    trees: dict[str, ast.Module] = {}
    errors: list[str] = []
    for rel, text in sorted(sources.items()):
        try:
            trees[rel] = ast.parse(text)
        except SyntaxError as exc:
            errors.append(f"{rel}: syntax error: {exc}")
    return trees, errors


def _check_function_length(trees: dict[str, ast.Module]) -> Check:
    offenders: list[str] = []
    for rel, tree in trees.items():
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                length = node.end_lineno - node.lineno + 1
                if length > MAX_FUNCTION_LINES:
                    offenders.append(f"{rel}:{node.name}={length}")
    return Check(
        "function_length",
        3.0,
        not offenders,
        f"all functions <= {MAX_FUNCTION_LINES} lines"
        if not offenders
        else f"functions over {MAX_FUNCTION_LINES} lines: {', '.join(offenders[:6])}",
    )


def _check_module_length(sources: dict[str, str]) -> Check:
    offenders = [
        f"{rel}={len(text.splitlines())}"
        for rel, text in sorted(sources.items())
        if len(text.splitlines()) > MAX_MODULE_LINES
    ]
    return Check(
        "module_length",
        1.5,
        not offenders,
        f"all modules <= {MAX_MODULE_LINES} lines" if not offenders else f"too long: {', '.join(offenders)}",
    )


def _check_nesting(trees: dict[str, ast.Module]) -> Check:
    offenders: list[str] = []
    for rel, tree in trees.items():
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                depth = _max_depth(node)
                if depth > MAX_NESTING:
                    offenders.append(f"{rel}:{node.name}={depth}")
    return Check(
        "nesting_depth",
        1.5,
        not offenders,
        f"control nesting <= {MAX_NESTING}" if not offenders else f"too deep: {', '.join(offenders[:6])}",
    )


def _check_clean_code(sources: dict[str, str], trees: dict[str, ast.Module]) -> Check:
    offenders: list[str] = []
    for rel, text in sorted(sources.items()):
        if TODO_RE.search(text):
            offenders.append(f"{rel}: TODO/FIXME marker")
        tree = trees.get(rel)
        if tree is None:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                if node.func.id in DEBUG_CALLS:
                    offenders.append(f"{rel}:{node.lineno}: {node.func.id}()")
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                names = [alias.name for alias in node.names]
                if any(name.split(".")[0] == "pdb" for name in names):
                    offenders.append(f"{rel}: pdb import")
    return Check(
        "clean_code",
        3.0,
        not offenders,
        "no debug prints/eval/TODO/pdb" if not offenders else "; ".join(offenders[:6]),
    )


def _check_exception_hygiene(trees: dict[str, ast.Module]) -> Check:
    offenders: list[str] = []
    for rel, tree in trees.items():
        for node in ast.walk(tree):
            if not isinstance(node, ast.ExceptHandler):
                continue
            if node.type is None:
                offenders.append(f"{rel}:{node.lineno}: bare except")
                continue
            swallow = all(
                isinstance(stmt, ast.Pass)
                or (
                    isinstance(stmt, ast.Expr)
                    and isinstance(stmt.value, ast.Constant)
                    and (stmt.value.value is Ellipsis or isinstance(stmt.value.value, str))
                )
                for stmt in node.body
            )
            names: list[str] = []
            if isinstance(node.type, ast.Name):
                names = [node.type.id]
            elif isinstance(node.type, ast.Tuple):
                names = [elt.id for elt in node.type.elts if isinstance(elt, ast.Name)]
            if swallow and any(name in {"Exception", "BaseException"} for name in names):
                offenders.append(f"{rel}:{node.lineno}: swallowed {node.type.id}")
    return Check(
        "exception_hygiene",
        1.5,
        not offenders,
        "no bare except / swallowed exceptions" if not offenders else "; ".join(offenders[:6]),
    )


def _check_api_docs(sluice: Any) -> Check:
    problems: list[str] = []
    for name in ("Broker", "Producer", "Transaction", *MODEL_CLASSES):
        cls = getattr(sluice, name, None)
        if cls is None:
            problems.append(f"missing {name}")
        elif not inspect.getdoc(cls):
            problems.append(f"{name} has no docstring")
    targets = [
        ("Broker", BROKER_METHODS),
        ("Producer", PRODUCER_METHODS),
        ("Transaction", TRANSACTION_METHODS),
    ]
    for class_name, methods in targets:
        cls = getattr(sluice, class_name, None)
        if cls is None:
            continue
        for method in methods:
            obj = getattr(cls, method, None)
            if obj is None:
                problems.append(f"{class_name}.{method} is missing")
            elif not inspect.getdoc(obj):
                problems.append(f"{class_name}.{method} has no docstring")
    return Check(
        "api_docs",
        3.0,
        not problems,
        "public classes and methods documented" if not problems else "; ".join(problems[:8]),
    )


def _check_global_state(trees: dict[str, ast.Module]) -> Check:
    offenders: list[str] = []
    mutable_nodes = (ast.List, ast.Dict, ast.Set, ast.ListComp, ast.DictComp, ast.SetComp)
    for rel, tree in trees.items():
        for node in ast.walk(tree):
            if isinstance(node, ast.Global):
                offenders.append(f"{rel}:{node.lineno}: global {'/'.join(node.names)}")
        for stmt in tree.body:
            if isinstance(stmt, ast.Assign) and isinstance(stmt.value, mutable_nodes):
                for target in stmt.targets:
                    if isinstance(target, ast.Name) and not _is_constant_name(target.id):
                        offenders.append(f"{rel}:{stmt.lineno}: module-level mutable {target.id}")
            if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.value, mutable_nodes):
                target = stmt.target
                if isinstance(target, ast.Name) and not _is_constant_name(target.id):
                    offenders.append(f"{rel}:{stmt.lineno}: module-level mutable {target.id}")
    return Check(
        "no_global_state",
        1.5,
        not offenders,
        "no global statements or module-level mutable state" if not offenders else "; ".join(offenders[:6]),
    )


def run_quality_checks(sources: dict[str, str], sluice: Any) -> dict[str, Any]:
    """Run all quality checks and return a 0-15 score plus details."""
    trees, parse_errors = _parse_all(sources)
    if parse_errors:
        return {
            "score": 0.0,
            "max": 15.0,
            "parse_ok": False,
            "floor_ok": False,
            "checks": [{"id": "parse", "weight": 15.0, "passed": False, "detail": "; ".join(parse_errors)}],
        }
    checks = [
        _check_function_length(trees),
        _check_module_length(sources),
        _check_nesting(trees),
        _check_clean_code(sources, trees),
        _check_exception_hygiene(trees),
        _check_api_docs(sluice),
        _check_global_state(trees),
    ]
    score = sum(check.weight for check in checks if check.passed)
    floor_ok = all(
        check.passed for check in checks if check.id in {"clean_code", "api_docs", "exception_hygiene"}
    )
    return {
        "score": round(score, 2),
        "max": 15.0,
        "parse_ok": True,
        "floor_ok": floor_ok,
        "checks": [
            {"id": c.id, "weight": c.weight, "passed": c.passed, "detail": c.detail} for c in checks
        ],
    }
