#!/usr/bin/env python
"""Content fingerprints and cross-delivery dedup check for the Sluice task package.

Usage (from the repository root)::

    python identify.py            # print fingerprints of the task package
    python identify.py --check    # compare file contents with sibling deliveries

The fingerprints make the delivered materials traceable; ``--check`` shows
that the task content is original rather than copied from another delivery.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DELIVERIES = ROOT.parent
SELF_NAME = ROOT.name
IGNORE_DIRS = {
    ".git",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    ".mypy_cache",
    ".venv",
    "venv",
    "node_modules",
    ".next",
    ".nuxt",
    ".svelte-kit",
    ".turbo",
    ".cache",
    "dist",
    "build",
    "target",
    "coverage",
}
IGNORE_SUFFIXES = (".pyc", ".pyo")
BOILERPLATE = {".gitignore", ".gitattributes", "LICENSE", "LICENSE-DOCS.md", "pytest.ini"}
MAX_HASH_BYTES = 2 * 1024 * 1024


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 16), b""):
            digest.update(chunk)
    return digest.hexdigest()


def iter_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        if any(part in IGNORE_DIRS for part in rel.parts):
            continue
        if path.suffix in IGNORE_SUFFIXES:
            continue
        files.append(path)
    return files


def manifest(root: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    for path in iter_files(root):
        rel = path.relative_to(root).as_posix()
        if rel.startswith("evidence/"):
            continue
        if rel == "identify.py" or rel == "SHA256SUMS":
            continue
        result[rel] = sha256_file(path)
    return result


def group_digest(files: dict[str, str], prefixes: tuple[str, ...]) -> str:
    digest = hashlib.sha256()
    for rel in sorted(rel for rel in files if any(rel.startswith(prefix) for prefix in prefixes)):
        digest.update(rel.encode("utf-8"))
        digest.update(b"\0")
        digest.update(files[rel].encode("ascii"))
        digest.update(b"\n")
    return digest.hexdigest()


def print_fingerprints() -> None:
    files = manifest(ROOT)
    overall = hashlib.sha256()
    for rel in sorted(files):
        overall.update(rel.encode("utf-8"))
        overall.update(b"\0")
        overall.update(files[rel].encode("ascii"))
        overall.update(b"\n")
    groups = {
        "task_statement": ("harbor/instruction.md", "TASK.md"),
        "starter_workspace": ("harbor/environment/workspace/",),
        "verifier_and_hidden": ("harbor/tests/",),
        "reference_solution": ("harbor/solution/",),
        "rubric_and_governance": (
            "RUBRIC.md",
            "BLOCKING_CRITERIA.md",
            "SOURCES_AND_LICENSES.md",
            "MODEL_TRIAL.md",
            "README.md",
        ),
    }
    print("task: ClawHunt #22800 - Sluice transactional messaging feature (message middleware)")
    print(f"files (excluding evidence/ and identify.py): {len(files)}")
    print(f"content_fingerprint_sha256: {overall.hexdigest()}")
    for name, prefixes in groups.items():
        print(f"{name}: {group_digest(files, prefixes)}")
    statement = ROOT / "harbor" / "instruction.md"
    if statement.is_file():
        print(f"instruction_sha256: {sha256_file(statement)}")


def check_dedup() -> int:
    own = manifest(ROOT)
    own_by_hash: dict[str, list[str]] = {}
    for rel, digest in own.items():
        own_by_hash.setdefault(digest, []).append(rel)
    siblings = sorted(
        path
        for path in DELIVERIES.glob("clawhunt-*")
        if path.is_dir() and path.name != SELF_NAME and path.resolve() != ROOT
    )
    matches: list[dict[str, str]] = []
    compared = 0
    for sibling in siblings:
        for path in iter_files(sibling):
            if path.stat().st_size > MAX_HASH_BYTES:
                continue
            digest = sha256_file(path)
            compared += 1
            if digest in own_by_hash:
                rel = path.relative_to(sibling).as_posix()
                for own_rel in own_by_hash[digest]:
                    matches.append(
                        {
                            "sibling": sibling.name,
                            "sibling_file": rel,
                            "own_file": own_rel,
                            "sha256": digest,
                            "boilerplate": path.name in BOILERPLATE or own_rel in BOILERPLATE,
                        }
                    )
    substantive = [item for item in matches if not item["boilerplate"]]
    print(f"sibling deliveries compared: {len(siblings)}")
    print(f"sibling files hashed: {compared}")
    print(f"identical-content matches: {len(matches)} (substantive: {len(substantive)})")
    for item in matches:
        tag = "boilerplate" if item["boilerplate"] else "SUBSTANTIVE"
        print(f"  [{tag}] {item['sibling']}/{item['sibling_file']} == {item['own_file']}")
    if substantive:
        print("RESULT: substantive overlap found — review before delivery")
        return 1
    print("RESULT: no substantive overlap with sibling deliveries (task content is original)")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Sluice task package fingerprints / dedup check")
    parser.add_argument("--check", action="store_true", help="compare with sibling deliveries")
    parser.add_argument("--json", action="store_true", help="print machine-readable fingerprints")
    args = parser.parse_args()
    if args.check:
        return check_dedup()
    if args.json:
        files = manifest(ROOT)
        print(json.dumps({"files": files}, indent=1))
        return 0
    print_fingerprints()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
