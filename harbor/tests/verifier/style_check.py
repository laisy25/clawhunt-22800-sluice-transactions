"""Executable style/convention checks for a Sluice submission (10 points)."""

from __future__ import annotations

import ast
import re
from typing import Any

MAX_LINE_LENGTH = 100
SNAKE_RE = re.compile(r"^_?[a-z][a-z0-9_]*$")
DUNDER_RE = re.compile(r"^__[a-z0-9_]+__$")
PASCAL_RE = re.compile(r"^_?[A-Z][A-Za-z0-9]*$")


def _normalise(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n")


def _check_line_length(sources: dict[str, str]) -> tuple[bool, str]:
    offenders: list[str] = []
    for rel, raw in sorted(sources.items()):
        for number, line in enumerate(_normalise(raw).split("\n"), start=1):
            if len(line) > MAX_LINE_LENGTH:
                offenders.append(f"{rel}:{number} ({len(line)} chars)")
    ok = not offenders
    return ok, "all lines <= 100 chars" if ok else f"lines over 100 chars: {', '.join(offenders[:6])}"


def _check_whitespace(sources: dict[str, str]) -> tuple[bool, str]:
    offenders: list[str] = []
    for rel, raw in sorted(sources.items()):
        text = _normalise(raw)
        if not text.endswith("\n"):
            offenders.append(f"{rel}: missing final newline")
        for number, line in enumerate(text.split("\n"), start=1):
            if "\t" in line:
                offenders.append(f"{rel}:{number}: tab")
            if line != line.rstrip(" "):
                offenders.append(f"{rel}:{number}: trailing whitespace")
    ok = not offenders
    return ok, "no tabs/trailing whitespace, final newline present" if ok else "; ".join(offenders[:6])


def _check_docstrings(trees: dict[str, ast.Module]) -> tuple[bool, str]:
    missing = [rel for rel, tree in sorted(trees.items()) if not ast.get_docstring(tree)]
    ok = not missing
    return ok, "every module has a docstring" if ok else f"missing module docstring: {', '.join(missing)}"


def _check_naming(trees: dict[str, ast.Module]) -> tuple[bool, str]:
    offenders: list[str] = []
    for rel, tree in sorted(trees.items()):
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                name = node.name
                if not (SNAKE_RE.match(name) or DUNDER_RE.match(name)):
                    offenders.append(f"{rel}:{node.lineno}: function {name!r}")
            elif isinstance(node, ast.ClassDef):
                if not PASCAL_RE.match(node.name):
                    offenders.append(f"{rel}:{node.lineno}: class {node.name!r}")
    ok = not offenders
    return ok, "snake_case functions, PascalCase classes" if ok else "; ".join(offenders[:6])


def _check_imports(trees: dict[str, ast.Module]) -> tuple[bool, str]:
    offenders: list[str] = []
    for rel, tree in sorted(trees.items()):
        body = list(tree.body)
        if (
            body
            and isinstance(body[0], ast.Expr)
            and isinstance(body[0].value, ast.Constant)
            and isinstance(body[0].value.value, str)
        ):
            body = body[1:]
        seen_non_import = False
        for node in body:
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                if seen_non_import:
                    offenders.append(f"{rel}:{node.lineno}: import after code")
                if isinstance(node, ast.ImportFrom) and any(alias.name == "*" for alias in node.names):
                    offenders.append(f"{rel}:{node.lineno}: wildcard import")
            else:
                seen_non_import = True
    ok = not offenders
    return ok, "imports at top, no wildcard imports" if ok else "; ".join(offenders[:6])


def run_style_checks(sources: dict[str, str]) -> dict[str, Any]:
    """Return a 0-10 style score and per-check details."""
    trees: dict[str, ast.Module] = {}
    parse_errors: list[str] = []
    for rel, raw in sorted(sources.items()):
        try:
            trees[rel] = ast.parse(_normalise(raw))
        except SyntaxError as exc:
            parse_errors.append(f"{rel}: {exc}")
    if parse_errors:
        return {
            "score": 0.0,
            "max": 10.0,
            "checks": [{"id": "parse", "passed": False, "detail": "; ".join(parse_errors)}],
        }
    checks = [
        ("line_length", 2.5, *_check_line_length(sources)),
        ("whitespace", 2.0, *_check_whitespace(sources)),
        ("module_docstrings", 2.0, *_check_docstrings(trees)),
        ("naming", 1.5, *_check_naming(trees)),
        ("imports", 2.0, *_check_imports(trees)),
    ]
    score = sum(weight for _name, weight, ok, _detail in checks if ok)
    return {
        "score": round(score, 2),
        "max": 10.0,
        "checks": [
            {"id": name, "weight": weight, "passed": ok, "detail": detail}
            for name, weight, ok, detail in checks
        ],
    }
