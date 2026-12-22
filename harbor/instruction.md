# SluiceMQ — Transactional Messaging for an In-Process Broker

## Context

`sluice` is a small in-process message broker (topics, partitions, append-only
logs, consumer-group offsets, deterministic clock).  The starter workspace in
`/app` implements the non-transactional baseline; `tests/test_public.py`
passes.  Product wants **exactly-once-style transactional messaging**: an
idempotent producer protocol, atomic multi-partition transactions, staged
consumer-offset commits, `read_committed` isolation with a last stable offset,
transaction timeouts and producer-epoch fencing.

## Your task

Implement the feature described in **`docs/SPEC.md`** (authoritative) on top of
the starter:

1. **Producer sessions** — `Broker.create_producer(transactional=..., idempotent=..., producer_id=...)`,
   returning a `Producer`; resuming a `producer_id` bumps its epoch and fences
   the previous session.
2. **Idempotent produce** — per-partition sequences with `DEDUP_WINDOW = 5`
   replay cache; duplicates return the original offset with `duplicate=True`
   and never append; gaps and stale sequences raise `OutOfOrderSequenceError`.
3. **Transactions** — `Producer.begin_transaction(timeout_ms=None)` →
   `Transaction` with `produce`, `send_offsets`, `commit`, `abort`; records are
   pending until commit; abort/timeout/fencing apply nothing.
4. **Visibility and LSO** — `Broker.last_stable_offset`; `fetch` supports
   `isolation_level="read_committed"` (skips aborted records, never returns at
   or beyond the LSO, preserves `next_offset` semantics).
5. **Atomic offsets** — `Transaction.send_offsets` stages `commit_offset`
   writes applied atomically on commit and discarded otherwise.
6. **Timeouts and fencing** — `advance_time` expires transactions at
   `deadline <= now`, aborting them; epoch takeover aborts the old session's
   active transaction and rejects every later call from it.

Keep every baseline behaviour intact.  Per the spec you may modify or add only
`sluice/**/*.py` and must add `tests/test_transactions.py`.

## Acceptance

The hidden verifier runs **only through the public API exported from
`sluice`**.  It checks: API shape; 38 hidden functional cases across producer
sessions, idempotence, transactions, LSO/isolation, offset atomicity, timeouts
and fencing; the protected public suite; and randomized differential invariants
against an independent oracle.  It also runs your new tests against
reference-grade implementations with injected defects (your tests must pass on a
correct implementation and fail on defective ones).

| Dimension | Points | Gate |
| --- | --- | --- |
| Functional correctness (API + hidden + public + invariants) | 50 | BC-1: all must pass |
| Code quality (docstrings, types, size, cleanliness) | 15 | BC-4 floor |
| Test quality (new tests pass on reference, catch ≥2/3 faults) | 15 | BC-3 |
| Modification scope (protected files, imports, allowed paths) | 10 | BC-2 |
| Code conventions (line length, naming, imports, whitespace) | 10 | — |

`resolved = true` (reward 1) requires all four blocking criteria and a total
score ≥ 85/100.  Full detail is in `RUBRIC.md` and `BLOCKING_CRITERIA.md` in the
task package; the rules you must satisfy are all restated in `docs/SPEC.md` §6.

## Rules

* **Do not** change `tests/test_public.py`, `docs/SPEC.md`, `README.md`,
  `pyproject.toml`, `.gitignore`, or add files outside `sluice/**/*.py` and
  `tests/test_transactions.py`.  Protected files are SHA-256 checked.
* **Do not** import private helpers in `tests/test_transactions.py`; tests are
  re-run against other conforming implementations.  Use `from sluice import ...`.
* Only the allowed pure-Python standard-library modules may be imported under
  `sluice/`; no file/network/process/thread/time access, no `eval`/`exec`.
* Code style/quality limits are listed in `docs/SPEC.md` §6 (e.g. lines ≤ 100
  chars, functions ≤ 90 lines, module docstrings, public docstrings, no debug
  prints or TODO markers, no global mutable state).
* The runtime is single-threaded and deterministic; do not use wall-clock time.

## Environment and commands

```bash
cd /app
python -m pytest -q                      # public suite + your tests
python -m ruff check sluice tests         # style check (ruff config in pyproject.toml)
```

Python ≥ 3.10, pytest 9.2.0, ruff 0.17.6; no third-party runtime dependencies;
no network.  The same commands run on this machine without Docker.

## Deliverables (in `/app`)

* Working implementation under `sluice/` satisfying `docs/SPEC.md` §3–§4.
* `tests/test_transactions.py`: black-box tests of the new feature (aim for
  ≥ 6 test functions and ≥ 15 assertions covering duplicates, commit/abort,
  LSO blocking, offsets, timeout and fencing).
* All public tests still green; ruff clean.
