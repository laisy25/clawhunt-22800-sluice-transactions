# Sluice specification (v1.0)

This document is the **authoritative contract** for the Sluice in-process
message broker.  The starter code implements sections 1–2 only.  Section 3 is
the feature you must implement.  Hidden acceptance tests exercise every rule
in this document through the public API exported from `sluice`; private helper
names and module layout are up to you.

Sluice is single-threaded: every call completes atomically with respect to
every other call, and the broker owns its own deterministic clock.  Do not use
wall-clock time, threads or external services.

---

## 1. Model

A `Broker` owns named **topics**, each with a fixed number of **partitions**.
A partition is an append-only log: offsets `0, 1, 2, ...` are assigned in
append order and never change.  The next offset to be assigned is the
**high watermark** (`high_watermark`).  Point-in-time values are exposed by
`Broker.high_watermark(topic, partition)`.

Each record stores `topic`, `partition`, `offset`, an opaque `value`, an
optional `key` (`str` or `bytes`), a `headers` mapping (`str -> str`), and
`timestamp_ms`.  The broker never inspects, copies or serialises `value`.

A transaction can move records through these visibility states:

| state | meaning |
| --- | --- |
| `pending` | appended inside an active transaction; exists in the log, not yet decided |
| `committed` | visible to both isolation levels |
| `aborted` | still occupies its offset, but hidden from `read_committed` |

`read_uncommitted` fetches return **all** records in offset order, including
pending and aborted ones.  `read_committed` fetches return only committed
records below the **last stable offset** (LSO) and skip aborted records.

---

## 2. Baseline behaviour (already implemented)

### 2.1 Clock

* `Broker(transaction_timeout_ms=60_000)` — default transaction lifetime in
  milliseconds; must be a positive `int` (booleans are rejected), else
  `ValueError`.
* `broker.now_ms` — starts at `0`; only `advance_time` moves it.
* `broker.advance_time(ms) -> int` — `ms` must be a non-negative `int`
  (booleans rejected), else `ValueError`.  Adds `ms` to the clock, returns the
  new `now_ms`, then expires timed-out transactions (section 3.6).

### 2.2 Topics

* `create_topic(name, partitions=1)` — `name` must be a non-empty string after
  stripping; `partitions` a positive `int` (booleans rejected); otherwise
  `ValueError`.  Registering an existing name raises `TopicExistsError`.
  Partition counts never change.
* `list_topics() -> list[str]` — sorted names.
* `partition_count(topic) -> int`.
* Any other operation naming an unknown topic raises `UnknownTopicError`.
* A partition must be an `int` (booleans rejected) with
  `0 <= partition < partition_count`; otherwise `UnknownPartitionError`.

### 2.3 Append and partition resolution

`Broker.produce(topic, value, *, key=None, partition=None, headers=None, timestamp_ms=None) -> ProduceResult`

* Target partition: an explicit `partition` wins; otherwise a non-`None` `key`
  is hashed with `zlib.crc32(key_bytes) % partition_count`, where `key_bytes`
  is the raw `bytes` for a `bytes` key and `key.encode("utf-8")` for a `str`
  key; otherwise the topic's round-robin counter is used.  The counter starts
  at `0`; **after** a record is actually appended through it, the counter
  becomes `(chosen_partition + 1) % partition_count`.  Calls that fail
  validation, duplicate replays, and appends with an explicit partition or a
  key never advance the counter.
* `key` must be `str`, `bytes` or `None`, else `ValueError`.
* `headers` must be `None` or a mapping of `str -> str`; it is copied, so
  later mutation of the caller's dict does not change the stored record, else
  `ValueError`.
* `timestamp_ms` is `None` (use `broker.now_ms`) or a non-negative `int`
  (booleans rejected), else `ValueError`.
* Raw appends are immediately **committed**; a raw append never takes part in
  a transaction.  It returns `ProduceResult(topic, partition, offset)` with the
  optional fields left at their defaults.

### 2.4 Fetch (baseline)

`Broker.fetch(topic, partition, offset, *, max_records=100, max_bytes=None, isolation_level="read_uncommitted") -> FetchResult`

* `isolation_level` must be `"read_uncommitted"` or `"read_committed"`, else
  `ValueError`.  Baseline implements `read_uncommitted`; `read_committed` is
  part of the feature.
* `max_records` must be a non-negative `int` (booleans rejected); `max_bytes`
  must be `None` or a non-negative `int` (booleans rejected); else `ValueError`.
* `offset` must be an `int` (booleans rejected) with
  `0 <= offset <= high_watermark`; otherwise `OffsetOutOfRangeError`.  Fetching
  exactly at the high watermark is legal and returns an empty list.
* Payload size for the byte budget is `len(value.encode("utf-8"))` for `str`,
  `len(value)` for `bytes`/`bytearray`, and `0` for anything else
  (`sluice.payload_size`).
* Scan offsets upward from `offset`; stop when `max_records` records have been
  collected, when the partition end is reached, or before adding a record that
  would push the collected payload size over `max_bytes`.  If the first
  candidate alone exceeds `max_bytes` it is still returned (at least one
  record when one is available and `max_records > 0`); `max_records == 0`
  always returns no records and `next_offset == offset`.
* `FetchResult.records` is in offset order; `FetchResult.next_offset` is the
  offset immediately after the last scanned record; `high_watermark` is the
  current high watermark; `last_stable_offset` is defined in section 3.4.
* Baseline `read_committed` raises `NotImplementedError`.

### 2.5 Consumer-group offsets

* `commit_offset(group, topic, partition, offset)` — `group` must be a
  non-empty string after stripping, else `ValueError`; the topic/partition must
  exist; `offset` must be in `[0, high_watermark]`, else
  `OffsetOutOfRangeError`.  The last commit for a `(group, topic, partition)`
  key wins; committing a lower offset is allowed.
* `fetch_committed(group, topic, partition) -> int | None` — `None` when the
  group has never committed for that partition; same validation as above.
* Offsets are independent of record visibility: committing an offset never
  makes records visible or invisible.

### 2.6 Errors

All errors derive from `sluice.SluiceError` (a subclass of `Exception`) and are
exported from `sluice`: `TopicExistsError`, `UnknownTopicError`,
`UnknownPartitionError`, `OffsetOutOfRangeError`, `UnknownProducerError`,
`ProducerFencedError`, `OutOfOrderSequenceError`, `TransactionError`,
`InvalidTransactionStateError`, `TransactionTimeoutError`.

---

## 3. Feature: idempotent producers and transactional messaging

You must implement the missing public API and replace the baseline stubs:

* `Broker.create_producer(*, transactional=None, idempotent=None, producer_id=None) -> Producer`
* `Broker.last_stable_offset(topic, partition) -> int`
* `Broker.fetch(..., isolation_level="read_committed")`
* `Broker.advance_time` expiry of transactions
* `Producer` (exported from `sluice`): `produce`, `begin_transaction`, `next_sequence`
* `Transaction` (exported from `sluice`): `produce`, `send_offsets`, `commit`, `abort`
* `DEDUP_WINDOW` (exported from `sluice`) — must equal `5`.

Keep every baseline behaviour intact.  `tests/test_public.py` is protected and
must keep passing.

### 3.1 Producer sessions

`create_producer` returns a `Producer` with attributes `producer_id: int`,
`epoch: int`, `transactional: bool`, `idempotent: bool`.

* **New session** (`producer_id is None`): allocate the next `producer_id`,
  starting at `1`; `epoch = 0`.  If `transactional` is `None` it defaults to
  `False`.  If `idempotent` is `None` it defaults to the resolved value of
  `transactional`.  A transactional producer is always idempotent:
  `transactional=True, idempotent=False` raises `ValueError`.
  `transactional=False, idempotent=True` is allowed (idempotent-only).
  Non-`bool` non-`None` flags raise `ValueError`.
* **Resume / takeover** (`producer_id` given): `producer_id` must be an `int`
  (booleans rejected; else `ValueError`) that was previously created, else
  `UnknownProducerError`.  `transactional`/`idempotent` left as `None` inherit
  the original session's flags; an explicit value that differs from the
  original raises `ValueError`.  The new session gets `epoch = old_epoch + 1`
  and **fences** the previous session (section 3.7).  Sequence tracking starts
  fresh for the new epoch.
* A session's `producer_id` never changes; `epoch` never decreases.

### 3.2 Sequences and idempotence

Sequence tracking is keyed by `(producer session, topic, partition)` and starts
at `0`.  For an idempotent producer, each append carries a sequence number:

* `sequence=None` means "the next expected sequence" for the resolved
  partition.  That is the only way to advance to a sequence that is neither
  the next expected value nor a cached duplicate.
* `sequence` must be an `int` (booleans rejected) `>= 0`, else `ValueError`.
  A non-idempotent producer rejects an explicit `sequence` with `ValueError`.
* Let `expected` be the next expected sequence and `recent` the set of the
  last `DEDUP_WINDOW` accepted sequences (i.e. `expected - 5 <= seq < expected`):
  * `seq == expected` — accept: append the record, set `expected = seq + 1`,
    remember `recent[seq] = offset` (evict entries `< expected - 5`).
  * `seq in recent` — **duplicate**: append nothing and change no state
    (in particular the round-robin counter does not advance); return
    `ProduceResult(topic, partition, offset=<original offset>,
    sequence=seq, duplicate=True, producer_id=..., epoch=...)`.
  * any other value (`seq > expected`, or `seq < expected - 5`, or a missing
    gap) — raise `OutOfOrderSequenceError`; append nothing and change no
    state.  The producer/transaction remains usable.
* The dedupe cache is keyed by sequence only; a duplicate replay returns the
  original offset even if its payload differs, and even if the original record
  was later aborted.  The original record's transaction membership never
  changes because of a replay.
* An accepted sequence is consumed even if its transaction later aborts; the
  next expected sequence keeps increasing.
* Sequence state is per epoch: takeovers reset it to `0`/empty.
* `producer.next_sequence(topic, partition) -> int` — return the next expected
  sequence for an idempotent producer; validate topic/partition; raise
  `ValueError` on a non-idempotent producer and `ProducerFencedError` on a
  fenced session.  It never appends or consumes a sequence.
* `Producer.produce(topic, value, *, key=None, partition=None, headers=None, timestamp_ms=None, sequence=None) -> ProduceResult`:
  * Non-transactional producer: append one immediately **committed** record
    (same validation and partition resolution as `Broker.produce`).  For an
    idempotent producer apply the sequence rules above; the result carries
    `sequence`, `duplicate`, `producer_id`, `epoch`.  For a non-idempotent
    producer `sequence` is `None` and the result's sequence fields are `None`
    (with `producer_id`/`epoch` still set).
  * Transactional producer: `Producer.produce` appends inside the currently
    active transaction when one exists (identical to `Transaction.produce`);
    with no active transaction it raises `InvalidTransactionStateError`.
    "Active transaction" means the producer's own transaction, not another
    producer's.

### 3.3 Transactions

`producer.begin_transaction(*, timeout_ms=None) -> Transaction`

* Requires `transactional=True`; otherwise `TransactionError`.
* On a fenced session: `ProducerFencedError`.
* At most one active transaction per producer at a time; opening a second
  raises `InvalidTransactionStateError`.  After a transaction is committed or
  aborted, a new one may be opened.
* `timeout_ms` is `None` (use `broker.transaction_timeout_ms`) or a positive
  `int` (booleans rejected), else `ValueError`.
* A transaction has `transaction_id: int` (unique per broker, starting at `1`),
  `state: TransactionState` (`"active"` / `"committed"` / `"aborted"`), and all
  appends are **pending** until the transaction is committed.

`Transaction.produce(topic, value, *, key=None, partition=None, headers=None, timestamp_ms=None, sequence=None) -> ProduceResult`

* Appends a **pending** record to the partition log immediately (it consumes an
  offset and advances the high watermark) and associates it with the
  transaction.  The result has the same shape as `Producer.produce`, including
  sequence/idempotence handling (section 3.2).
* Validation and partition resolution match `Broker.produce`.

`Transaction.send_offsets(group, topic, partition, offset) -> None`

* Stages a consumer-group offset commit.  Validation matches `commit_offset`
  (`group`, topic/partition, `offset` in `[0, high_watermark]` at call time).
  Validation happens at call time; a failing call raises and stages nothing.
* Staging the same `(group, topic, partition)` more than once in one
  transaction replaces the earlier value (last call wins).
* Staged offsets are invisible to `fetch_committed` until `commit()` and are
  discarded on abort/timeout/fencing.

`Transaction.commit() -> None`

* If the transaction is `active`: commit every pending record (all become
  visible to `read_committed`), then apply every staged offset.  A record and
  an offset staged together become effective together; a failed commit must
  leave neither applied.
* If already `committed`: `InvalidTransactionStateError`.
* If aborted by explicit `abort()`: `InvalidTransactionStateError`.
* If aborted by timeout: `TransactionTimeoutError`.
* If aborted by fencing: `ProducerFencedError`.
* A commit on an active transaction whose producer has been fenced or whose
  deadline has passed must abort it with the corresponding reason and raise
  `ProducerFencedError` / `TransactionTimeoutError` without applying anything.

`Transaction.abort() -> None`

* If the transaction is `active`: mark every pending record aborted, discard
  staged offsets, release its open-transaction markers, set state `aborted`.
* If already `aborted` (for any reason): no-op, returns `None` (idempotent).
* If `committed`: `InvalidTransactionStateError`.

`Transaction.produce` / `Transaction.send_offsets` follow the same state
errors as `commit` (`TransactionTimeoutError` when timed out, `ProducerFencedError`
when fenced, `InvalidTransactionStateError` when explicitly aborted or already
committed).  Calling them on a fenced producer raises `ProducerFencedError`.

`Producer.begin_transaction` / `Producer.produce` / `Producer.next_sequence`
follow the same fencing and state rules (section 3.8).

### 3.4 Visibility, last stable offset and fetch

* `Broker.last_stable_offset(topic, partition) -> int` — let `F` be the set of
  first (smallest) offsets on that partition of every **active** transaction
  that has appended at least one record to that partition.  If `F` is empty,
  the LSO is the high watermark; otherwise it is `min(F)`.
  Invariant: `0 <= LSO <= high_watermark`.  Every record at an offset below
  the LSO is committed or aborted; every open transaction's first record is at
  or above the LSO.
* `fetch(..., isolation_level="read_committed")`:
  * Validate arguments exactly as in section 2.4 (the offset range is
    `[0, high_watermark]`, *not* `[0, LSO]`).
  * Let `lso = last_stable_offset(topic, partition)`.
  * If `offset >= lso`: return no records and `next_offset == offset`
    (a consumer sitting at or beyond the LSO keeps its position and will see
    the records once the LSO advances).
  * Otherwise scan `pos = offset` upward while `pos < lso`:
    * an **aborted** record at `pos` is skipped: it is not returned, `pos`
      advances by one, and it does not charge the byte budget;
    * a **committed** record is returned subject to `max_records` and
      `max_bytes` exactly as in section 2.4; `pos` advances only when the
      record is returned;
    * stop when `max_records` records have been collected, when `pos` reaches
      `lso`, or before adding a record that would exceed `max_bytes` (unless
      no record has been collected yet).
  * `next_offset` is the final `pos`; `last_stable_offset` is `lso`.
  * A record that is committed but sits at or beyond the LSO (for example a
    later transaction committed while an earlier one is still open) must
    **not** be returned yet.
* `fetch(..., isolation_level="read_uncommitted")`: unchanged by transactions —
  it returns pending, committed and aborted records alike in offset order, and
  its `last_stable_offset` field is the current LSO (not the high watermark).
* `max_records == 0` behaves as in section 2.4 (no records, `next_offset ==
  offset`).

### 3.5 LSO examples (non-normative)

* Open transaction `T1` appends at offsets 5, 7 of partition 0; raw append at
  offset 6; `T1` is the only open transaction: `LSO = 5`.  A `read_committed`
  fetch from 0 returns records 0–4 only; from 5 returns nothing with
  `next_offset = 5`.  `T1.commit()` makes 5 and 7 visible together: LSO jumps
  to 8 (or to the first offset of the next open transaction) and a fetch from
  5 returns 5, 6, 7.
* Two open transactions: `T1` appends at 5, `T2` appends at 6; `T2.commit()`
  leaves `LSO = 5`; offset 6 stays invisible.  When `T1` aborts, `LSO` becomes
  7 and a fetch from 5 returns 6, skipping the aborted 5.
* If `T1` appends only to partition 1, partition 0's LSO is unaffected.

### 3.6 Timeouts

* Each transaction has `deadline = started_at + timeout_ms`, where `started_at`
  is `broker.now_ms` when `begin_transaction` was called.
* `advance_time` (after moving the clock) expires every active transaction with
  `deadline <= now_ms`, in ascending `transaction_id` order.  Expiry is an abort
  with reason "timeout": all its pending records become aborted, staged offsets
  are discarded, open-transaction markers are released, and `state` becomes
  `aborted`.
* `deadline == now_ms` counts as expired (a transaction started at 0 with
  `timeout_ms=1000` is active after `advance_time(999)` and expired after one
  more millisecond).
* After expiry, `tx.commit()` raises `TransactionTimeoutError`; `tx.produce`,
  `tx.send_offsets` raise `TransactionTimeoutError`; `tx.abort()` is a no-op;
  `tx.state == "aborted"`.  The producer may open a new transaction.
* Transactions that already committed or aborted are never expired.
* A transaction's deadline is independent of `timestamp_ms` values on its
  records.

### 3.7 Epoch takeover and fencing

* `create_producer(producer_id=p)` bumps the producer's epoch by one and
  returns a new session.  The previous session is **fenced**: every
  `Producer.produce`, `Producer.begin_transaction`, `Producer.next_sequence`
  call raises `ProducerFencedError`; every `Transaction.produce`,
  `Transaction.send_offsets`, `Transaction.commit` call on a transaction of the
  fenced session raises `ProducerFencedError`; `Transaction.abort` on an
  already-aborted transaction stays a no-op.
* If the fenced session had an **active** transaction, the broker aborts it
  immediately at takeover (reason "fenced"): its pending records become
  aborted, its staged offsets are discarded, its LSO markers are released.
  `tx.state` is `aborted`; `tx.commit()` raises `ProducerFencedError`.
* Fencing never changes records of already committed transactions and never
  touches raw appends or other producers.
* `create_producer(producer_id=p)` does not require the old session to be
  idle, only that the flags match the original session.
* The new epoch starts with empty sequence state and may begin a transaction
  immediately.

### 3.8 Error precedence summary

Unless a rule says otherwise, validate in this order:

1. producer fencing (`ProducerFencedError`);
2. transaction state (`TransactionTimeoutError` / `ProducerFencedError` /
   `InvalidTransactionStateError`, as in section 3.3);
3. argument and topic/partition validation (`ValueError` /
   `UnknownTopicError` / `UnknownPartitionError` / `OffsetOutOfRangeError`);
4. sequence rules (section 3.2).

A call that raises leaves the broker, the producer session and the transaction
in the state they had before the call (except that a detected fence/timeout
may move an active transaction to `aborted`, as specified above).

---

## 4. Invariants (all must hold at every quiescent point)

* **I1** For every partition: `0 <= last_stable_offset <= high_watermark`, and
  `high_watermark == number of appended records`.
* **I2** Every record below the LSO is committed or aborted; no active
  transaction has a record below the LSO.
* **I3** A `read_committed` fetch never returns an aborted record or a record
  at offset `>= LSO`; a `read_uncommitted` fetch returns precisely the records
  in `[offset, high_watermark)` in offset order.
* **I4** For every idempotent producer session and partition, the accepted
  sequences are exactly `0, 1, ..., expected - 1` (each once); a duplicate
  replay never appends and returns the original offset.
* **I5** Commits (record visibility and offset application) are all-or-nothing
  for a transaction; aborts/timeouts/fencing apply neither records nor offsets.
* **I6** At any moment at most one session per `producer_id` is current, and
  only the current epoch can append or commit.
* **I7** A transaction's records and staged offsets become visible atomically
  when and only when it commits.
* **I8** `Transaction.abort()` is idempotent on aborted transactions; a
  committed transaction can never be aborted.

---

## 5. Non-goals

Persistence/restart, replication, network transport, real wall-clock time,
thread safety, consumer-group membership/rebalancing, record retention or
compaction, message-size limits, transactions spanning brokers, serialisation
of `value` or `key` beyond the CRCs specified above.

---

## 6. Modification scope and submission rules

* You may modify or add Python modules under `sluice/` only (`.py` files).
* You must add `tests/test_transactions.py` exercising the new feature.  Tests
  must use only the public API exported from `sluice`, must pass against any
  conforming implementation (they are also run against reference-grade
  implementations with injected defects), and must not import private helpers
  such as `sluice.broker._...` or `sluice.transaction._...`.
* Every other file in the starter workspace is **protected**: changing
  `tests/test_public.py`, `docs/SPEC.md`, `README.md`, `pyproject.toml` or
  `.gitignore`, or adding any other file, fails the scope gate.
* `sluice/` may import only a small pure-Python standard-library allow-list
  (`__future__`, `abc`, `bisect`, `collections`, `copy`, `dataclasses`, `enum`,
  `functools`, `heapq`, `itertools`, `math`, `operator`, `re`, `string`,
  `types`, `typing`, `zlib`) and must not call `open`, `eval`, `exec`,
  `compile`, `__import__`, `input` or `breakpoint`.  No sockets, files,
  threads, subprocesses or `time`.
* Code quality rules: every module has a docstring; public classes
  (`Broker`, `Producer`, `Transaction`, `Record`, `ProduceResult`,
  `FetchResult`) and the public methods named in this spec have docstrings;
  functions are at most 90 lines, modules at most 900 lines, control-flow
  nesting at most 4; no `print`/`breakpoint`/`eval`/`exec`/`compile`,
  no `TODO`/`FIXME`/`XXX`/`HACK` markers, no `global` statements or
  module-level mutable state (uppercase constants excepted), no bare `except`
  and no swallowed `Exception`; lines at most 100 characters, no tabs or
  trailing whitespace, final newline present, snake_case functions,
  PascalCase classes, imports at the top without wildcards.
* `python -m pytest -q` must pass; `python -m ruff check sluice tests` should
  pass with the project's ruff configuration (`pyproject.toml`).
