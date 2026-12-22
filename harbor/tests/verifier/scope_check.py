"""Modification-scope, protected-file and forbidden-API checks for Sluice.

The solver may modify or add ``sluice/**/*.py`` and must add
``tests/test_transactions.py``.  Every other starter file is protected by
SHA-256.  Modules under ``sluice/`` may import only a pure-Python standard
library allow-list and must not use file/process/network/reflection escapes.
"""

from __future__ import annotations

import ast
import hashlib
from pathlib import Path
from typing import Any

ALLOWED_IMPORTS = {
    "__future__",
    "abc",
    "bisect",
    "collections",
    "copy",
    "dataclasses",
    "enum",
    "functools",
    "heapq",
    "itertools",
    "math",
    "operator",
    "re",
    "string",
    "types",
    "typing",
    "zlib",
}
FORBIDDEN_CALLS = {"open", "eval", "exec", "compile", "__import__", "input", "breakpoint"}
IGNORE_DIRS = {
    ".git",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    ".mypy_cache",
    ".venv",
    "venv",
    ".hg",
    ".svn",
    ".idea",
    ".vscode",
    "build",
    "dist",
    ".eggs",
}
IGNORE_FILE_NAMES = {".coverage", ".DS_Store"}
IGNORE_SUFFIXES = (".pyc", ".pyo", ".egg-info")


def sha256_file(path: Path) -> str:
    """Return the hex SHA-256 of ``path``."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 16), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _ignored(rel_parts: tuple[str, ...]) -> bool:
    for part in rel_parts:
        if part in IGNORE_DIRS or part.endswith(".egg-info"):
            return True
    return False


def check_scope(submission: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """Return the scope verdict for ``submission`` against ``manifest``."""
    protected: dict[str, str] = manifest["protected"]
    missing: list[str] = []
    changed: list[str] = []
    extra: list[str] = []

    for path in sorted(submission.rglob("*")):
        if not path.is_file():
            continue
        rel_path = path.relative_to(submission)
        if _ignored(rel_path.parts):
            continue
        rel = rel_path.as_posix()
        if path.name in IGNORE_FILE_NAMES or path.name.endswith(IGNORE_SUFFIXES):
            continue
        if rel.startswith("sluice/"):
            if not rel.endswith(".py"):
                extra.append(f"{rel} (only .py modules allowed under sluice/)")
            continue
        if rel == "tests/test_transactions.py":
            continue
        if rel in protected:
            continue
        extra.append(rel)

    for rel, expected in protected.items():
        target = submission / rel
        if not target.is_file():
            missing.append(rel)
        elif sha256_file(target) != expected:
            changed.append(rel)

    sluice_dir = submission / "sluice"
    forbidden_imports: list[str] = []
    wildcard_imports: list[str] = []
    forbidden_calls: list[str] = []
    syntax_errors: list[str] = []
    if not sluice_dir.is_dir():
        missing.append("sluice/")
    else:
        for path in sorted(sluice_dir.rglob("*.py")):
            rel = path.relative_to(submission).as_posix()
            try:
                tree = ast.parse(path.read_text(encoding="utf-8-sig"))
            except SyntaxError as exc:
                syntax_errors.append(f"{rel}: {exc}")
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        top = alias.name.split(".")[0]
                        if top not in ALLOWED_IMPORTS:
                            forbidden_imports.append(f"{rel}: import {alias.name}")
                elif isinstance(node, ast.ImportFrom):
                    if any(alias.name == "*" for alias in node.names):
                        wildcard_imports.append(f"{rel}: from {node.module} import *")
                    if node.level:
                        continue
                    top = (node.module or "").split(".")[0]
                    if top not in ALLOWED_IMPORTS:
                        forbidden_imports.append(f"{rel}: from {node.module} import ...")
                elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                    if node.func.id in FORBIDDEN_CALLS:
                        forbidden_calls.append(f"{rel}:{node.lineno}: {node.func.id}()")

    ok = not (
        missing
        or changed
        or extra
        or forbidden_imports
        or wildcard_imports
        or forbidden_calls
        or syntax_errors
    )
    return {
        "ok": ok,
        "missing": missing,
        "changed": changed,
        "extra": extra,
        "forbidden_imports": forbidden_imports,
        "wildcard_imports": wildcard_imports,
        "forbidden_calls": forbidden_calls,
        "syntax_errors": syntax_errors,
        "protected_count": len(protected),
    }
