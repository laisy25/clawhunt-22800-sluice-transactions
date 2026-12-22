# SluiceMQ transactional messaging — implementation report

## What was implemented

All feature work lives under `sluice/`; `tests/test_transactions.py` was added.
Protected files (`tests/test_public.py`, `docs/SPEC.md`, `README.md`,
`pyproject.toml`, `.gitignore`) and the untouched modules `sluice/__init__.py`,
`sluice/errors.py`, `sluice/model.py` were not modified.

### `sluice/broker.py` (rewritten)

* `_Partition` now stores per-record visibility states (`pending` / `committed`
  / `aborted`) and a per-transaction map of first offsets
  (`open_transactions: transaction_id -> first offset`), from which
  `last_stable_offset` is computed (`min` of first offsets, or the high
  watermark when no transaction is open).
* Producer sessions: `create_producer` allocates fresh ids from 1 with epoch 0,
  validates/defaults the `transactional` / `idempotent` flags, and on resume
  checks the id and flag compatibility, bumps the epoch, installs the new
  session and fences the old one (which aborts any transaction it still had
  open).
* Idempotent produce path shared by non-transactional producers, transactional
  producers and transactions: partition resolution, header/timestamp
  validation, sequence planning (next expected / replay within the 5-entry
  window / `OutOfOrderSequenceError`), append, sequence bookkeeping and result
  construction. Duplicate replays append nothing, return the original offset
  with `duplicate=True`, and change no state.
* `fetch` implements both isolation levels. `read_committed` validates offsets
  against the high watermark, stops at the LSO, skips aborted records without
  charging the byte budget, and preserves `next_offset` / limit semantics.
  `read_uncommitted` is otherwise unchanged but reports the current LSO.
* Transaction lifecycle state is applied atomically in single broker calls:
  `_commit_transaction` settles every pending record to `committed`, applies
  every staged offset and releases markers; `_abort_transaction` settles
  pending records to `aborted` and discards staged offsets. Markers are removed
  from every touched partition on both paths.
* `advance_time` moves the clock and then expires active transactions whose
  `deadline <= now_ms`, in ascending `transaction_id` order.
* Round-robin resolution no longer mutates state until a record is actually
  appended; the counter advances only for real appends that resolved through
  it.

### `sluice/transaction.py` (rewritten)

* `Producer`: session attributes, `produce` (committed append, or delegate to
  the active transaction, or `InvalidTransactionStateError` when none is open),
  `begin_transaction` (fencing / transactional / single-active / timeout
  validation), `next_sequence`, per-partition `_SequenceState`
  (`expected` + recent `sequence -> offset` window), and fencing helpers.
* `Transaction`: `produce`, `send_offsets` (validation at call time, last call
  per key wins, invisible until commit), `commit`, idempotent `abort`, deadline
  and fencing/state error precedence, and bounded pending/staged bookkeeping.
  Commit/abort/fence/timeout all go through the broker so records and staged
  offsets are applied together or not at all.

### `tests/test_transactions.py` (new, 29 tests)

Black-box tests importing only public names from `sluice`: API shape and error
hierarchy; producer flag defaults/validation; resume/epoch/flags; idempotent
sequences, replay window boundaries, gaps, stale sequences, validation and
per-partition/topic/producer scoping; transaction pending/commit/abort and
producer routing; duplicated and aborted-original replays; staged offsets
(visibility, last-wins, validation, pending high watermark, last-wins); LSO
blocking, later commits behind an open transaction, aborted skipping, per
partition behaviour and `read_committed` limits/offset rules; `read_uncommitted`
visibility and LSO field; timeout at the exact deadline, custom timeout, start
time, non-expiry of finished transactions and only-overdue expiry; epoch
takeover aborting the old transaction, fencing all old calls, resetting
sequences, preserving committed records and other producers; error precedence
and state-before-argument checks; `transaction_id` allocation and begin rules.

## Commands run and final output

From the workspace root, with `$env:PYTHONDONTWRITEBYTECODE='1'`:

```
> python -m pytest -q
....................................................................     [100%]
68 passed in 0.59s

> python -m ruff check sluice tests
All checks passed!
```

`68 = 39` protected baseline tests in `tests/test_public.py` + `29` new tests.
(pytest prints an unrelated `pytest_asyncio` deprecation warning on stderr; it
does not affect results.)

Additional verification (scratch, removed afterwards so it is not part of the
submission):

* **Randomized differential check** against an independently written oracle:
  40 seeds x 800 random operations (32,000 operations) across raw/producer/
  transaction appends, sequence choices, commit/abort, send_offsets, timeouts,
  fencing, both fetch isolation levels, offset commits and validation errors.
  After every operation the result and a full snapshot (history, high
  watermarks, LSOs, both fetches per partition, committed offsets,
  `next_sequence`, transaction states) matched the oracle: `ALL OK`.
* **Mutation check of the new tests** (10 injected faults, run in-process with
  `pytest.main`): timeout comparison `<` instead of `<=`; LSO always equal to
  the high watermark; abort applying staged offsets; fencing not aborting the
  old active transaction; dedupe/out-of-order rules removed; commit skipping
  staged offsets; `read_committed` ignoring the LSO; `send_offsets` skipping
  validation; `next_sequence` skipping the non-idempotent check; abort not
  settling records. Every fault made at least one new test fail (10/10).
* **AST audit of `sluice/`** against `docs/SPEC.md` §6: module docstrings,
  public class/method docstrings, line length <= 100, function length <= 90,
  control-flow nesting <= 4, allowed imports only, no forbidden builtins,
  `global`, bare/broad `except`, markers, tabs, trailing whitespace or missing
  final newlines. Only the starter's `__all__` in the untouched `__init__.py`
  is a non-uppercase module-level name, which is expected.

## Ambiguities in the spec and how they were resolved

1. **Round-robin advancement on failed/duplicate calls.** §2.3 says the counter
   "advances by one per such append". Resolution: the counter is advanced only
   when a record is actually appended; a duplicate replay or a validation /
   sequence error leaves it untouched. All append paths (raw, producer,
   transaction) share the topic counter.
2. **`key` validation with an explicit `partition`.** The starter only
   validated `key` when it was used for routing. §2.3 states `key` must be
   `str`, `bytes` or `None`, so it is now validated on every append path, even
   when an explicit partition wins. This only changes previously-invalid
   inputs.
3. **Fencing and `Transaction.abort`.** §3.7 lists `produce`, `send_offsets`
   and `commit` as always raising `ProducerFencedError` on a fenced session's
   transaction, and §3.8 puts fencing first; `abort` is not in that list.
   Resolution: `abort` follows §3.3's state rules (`None` if already aborted;
   `InvalidTransactionStateError` if committed). An active transaction owned
   by a fenced session is already aborted at takeover, so `abort` on it is the
   idempotent no-op. `produce` / `send_offsets` / `commit` check fencing before
   state, including on a transaction that was committed before the takeover.
4. **`Producer.produce` on a timed-out transactional producer.** Timeout aborts
   the transaction and releases the producer's active slot, so there is no
   active transaction and `Producer.produce` raises
   `InvalidTransactionStateError` per §3.3; the timed-out `Transaction` object
   itself keeps raising `TransactionTimeoutError` from `produce`,
   `send_offsets` and `commit`. This follows the literal "no active
   transaction" and "same state errors as commit" clauses.
5. **Non-transactional `begin_transaction`.** §3.3 names `TransactionError`;
   the base class is raised exactly (so `pytest.raises(TransactionError)` and
   any `SluiceError` catch both hold).
6. **`next_sequence` on a non-idempotent producer.** Fencing is checked first,
   then the `ValueError` for a non-idempotent producer, then topic/partition
   validation. The spec states both errors without a precedence for the mode
   check.
7. **Both timed out and later fenced.** If a transaction timed out before its
   producer was fenced, its recorded reason stays `timeout`; a later
   `commit`/`produce`/`send_offsets` still raises `ProducerFencedError` because
   §3.8 checks fencing first. Without a takeover, timeout errors are reported.
8. **Staged offset validation and replacement.** `send_offsets` validates
   `[0, high_watermark]` at call time, where the high watermark already
   includes the transaction's own pending appends. A failing call raises and
   stages nothing, leaving any earlier valid staged value for that key in
   place; the last successful staging call wins.
9. **State unchanged on rejected calls.** Failed `create_producer` calls do
   not consume a producer id, failed `begin_transaction` calls do not consume a
   transaction id, and a mismatched/unknown resume does not fence the current
   session.
10. **Commit atomicity.** Records and staged offsets are applied inside one
    broker method with no fallible steps after the state checks, so a commit
    either applies both or (after fencing/timeout, which abort first) neither.

## Limitations

* In-process, single-threaded and deterministic only; no persistence, restart,
  replication, network, retention/compaction, consumer-group membership or
  thread safety (all non-goals in §5).
* Idempotence state lives in the producer session object, so it exists only for
  the lifetime of that session/epoch; a new epoch starts from sequence 0 as
  specified. Dedupe state is also not shareable across producers.
* Dedupe is keyed by the resolved `(topic, partition)`. Replaying a sequence
  without an explicit `partition` or `key` resolves through the current
  round-robin cursor, which may differ from the original append's partition;
  callers that replay on multi-partition topics should pass the partition or
  key. (The spec defines tracking per resolved partition and the round-robin
  rule, so this is a consequence of the contract rather than an added
  restriction.)
* `Transaction` / `Producer` objects are created through `Broker` /
  `Producer.begin_transaction`; their constructors are internal wiring points
  and not intended for direct use by callers.
