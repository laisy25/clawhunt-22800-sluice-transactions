"""Sluice broker: topics, partitioned logs, transactions and the broker clock.

This is the reference implementation of ``docs/SPEC.md``.  The broker is
single-threaded and in-memory; every public call is one atomic step.  Log
entries carry their transactional visibility state, and each partition keeps an
index of the first offset of every transaction that is still open on it, which
makes the last stable offset an O(open transactions) minimum.
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass
from typing import Any

from .errors import (
    InvalidTransactionStateError,
    OffsetOutOfRangeError,
    OutOfOrderSequenceError,
    ProducerFencedError,
    TopicExistsError,
    TransactionError,
    TransactionTimeoutError,
    UnknownPartitionError,
    UnknownProducerError,
    UnknownTopicError,
)
from .model import FetchResult, ProduceResult, Record, TransactionState
from .transaction import (
    DEDUP_WINDOW,
    Producer,
    _ProducerState,
    _SequenceState,
    _TxContext,
)

DEFAULT_TRANSACTION_TIMEOUT_MS = 60_000
ISOLATION_LEVELS = ("read_uncommitted", "read_committed")
_PENDING = "pending"
_COMMITTED = "committed"
_ABORTED = "aborted"


def _key_bytes(key: str | bytes) -> bytes:
    """Return the byte representation used for key-based partitioning."""
    return key if isinstance(key, bytes) else key.encode("utf-8")


def payload_size(value: Any) -> int:
    """Return the byte budget charged for one opaque payload.

    Strings are measured as UTF-8, bytes-like payloads by length, and every
    other Python object is charged zero bytes (the broker does not serialise).
    """
    if isinstance(value, str):
        return len(value.encode("utf-8"))
    if isinstance(value, (bytes, bytearray)):
        return len(value)
    return 0


@dataclass
class _LogEntry:
    """A log entry plus the transactional visibility state of its record."""

    record: Record
    state: str = _COMMITTED
    tx_id: int | None = None


class _Partition:
    """In-memory append-only log for one partition."""

    def __init__(self) -> None:
        self.entries: list[_LogEntry] = []

    @property
    def high_watermark(self) -> int:
        """Next offset that will be assigned by an append."""
        return len(self.entries)


class Broker:
    """An in-process partitioned message broker with transactional produce.

    ``transaction_timeout_ms`` is the default lifetime of transactions created
    with ``Producer.begin_transaction(timeout_ms=None)``.  The broker owns a
    monotonic fake clock (``now_ms``) that only moves when ``advance_time`` is
    called, so tests are deterministic.
    """

    def __init__(self, transaction_timeout_ms: int = DEFAULT_TRANSACTION_TIMEOUT_MS) -> None:
        if (
            not isinstance(transaction_timeout_ms, int)
            or isinstance(transaction_timeout_ms, bool)
            or transaction_timeout_ms <= 0
        ):
            raise ValueError("transaction_timeout_ms must be a positive integer")
        self.transaction_timeout_ms = transaction_timeout_ms
        self._now_ms = 0
        self._topics: dict[str, list[_Partition]] = {}
        self._round_robin: dict[str, int] = {}
        self._offsets: dict[tuple[str, str, int], int] = {}
        self._producers: dict[int, _ProducerState] = {}
        self._transactions: dict[int, _TxContext] = {}
        self._open_first: dict[tuple[str, int], dict[int, int]] = {}
        self._next_producer_id = 1
        self._next_tx_id = 1

    # ------------------------------------------------------------------
    # clock
    # ------------------------------------------------------------------

    @property
    def now_ms(self) -> int:
        """Current value of the deterministic broker clock."""
        return self._now_ms

    def advance_time(self, ms: int) -> int:
        """Advance the broker clock by ``ms`` milliseconds and return ``now_ms``.

        After moving the clock every active transaction whose deadline is at
        or before the new time is aborted in ascending transaction-id order.
        """
        if not isinstance(ms, int) or isinstance(ms, bool) or ms < 0:
            raise ValueError("ms must be a non-negative integer")
        self._now_ms += ms
        self._expire_transactions()
        return self._now_ms

    def _expire_transactions(self) -> None:
        for tx_id in sorted(self._transactions):
            context = self._transactions[tx_id]
            if context.state is TransactionState.ACTIVE and self._now_ms >= context.deadline:
                self._abort_transaction(context, "timeout")

    # ------------------------------------------------------------------
    # topics
    # ------------------------------------------------------------------

    def create_topic(self, name: str, partitions: int = 1) -> None:
        """Register a topic with ``partitions`` partitions.

        Raises ``ValueError`` for an invalid name/count and ``TopicExistsError``
        when the name is already registered.
        """
        if not isinstance(name, str) or not name.strip():
            raise ValueError("topic name must be a non-empty string")
        if not isinstance(partitions, int) or isinstance(partitions, bool) or partitions < 1:
            raise ValueError("partitions must be a positive integer")
        if name in self._topics:
            raise TopicExistsError(f"topic already exists: {name}")
        self._topics[name] = [_Partition() for _ in range(partitions)]
        self._round_robin[name] = 0

    def list_topics(self) -> list[str]:
        """Return the registered topic names in sorted order."""
        return sorted(self._topics)

    def partition_count(self, topic: str) -> int:
        """Return the number of partitions of ``topic``."""
        return len(self._require_topic(topic))

    # ------------------------------------------------------------------
    # internal lookups and validation
    # ------------------------------------------------------------------

    def _require_topic(self, topic: str) -> list[_Partition]:
        partitions = self._topics.get(topic)
        if partitions is None:
            raise UnknownTopicError(f"unknown topic: {topic}")
        return partitions

    def _require_partition(self, topic: str, partition: int) -> _Partition:
        partitions = self._require_topic(topic)
        if not isinstance(partition, int) or isinstance(partition, bool):
            raise UnknownPartitionError(f"invalid partition: {partition!r}")
        if partition < 0 or partition >= len(partitions):
            raise UnknownPartitionError(f"partition {partition} out of range for topic {topic}")
        return partitions[partition]

    def _resolve_partition(
        self, topic: str, key: str | bytes | None, partition: int | None
    ) -> int:
        """Resolve the target partition for an append.

        An explicit partition wins; otherwise a key is hashed with CRC32; a
        record without key or partition goes to the next partition of the
        topic's round-robin counter.
        """
        count = len(self._require_topic(topic))
        if key is not None and not isinstance(key, (str, bytes)):
            raise ValueError("key must be str, bytes or None")
        if partition is not None:
            self._require_partition(topic, partition)
            return partition
        if key is not None:
            return zlib.crc32(_key_bytes(key)) % count
        return self._round_robin.get(topic, 0) % count

    def _note_round_robin(
        self, topic: str, partition: int, key: str | bytes | None, explicit: int | None
    ) -> None:
        """Advance the round-robin counter after an append routed through it."""
        if key is not None or explicit is not None:
            return
        count = len(self._require_topic(topic))
        self._round_robin[topic] = (partition + 1) % count

    def _validate_offset(self, topic: str, partition: int, offset: int) -> _Partition:
        """Validate a fetch/commit offset against the partition log."""
        log = self._require_partition(topic, partition)
        if not isinstance(offset, int) or isinstance(offset, bool):
            raise OffsetOutOfRangeError(f"invalid offset: {offset!r}")
        if offset < 0 or offset > log.high_watermark:
            raise OffsetOutOfRangeError(
                f"offset {offset} out of range [0, {log.high_watermark}] for {topic}[{partition}]"
            )
        return log

    @staticmethod
    def _validate_headers(headers: dict[str, str] | None) -> dict[str, str]:
        if headers is None:
            return {}
        if not isinstance(headers, dict):
            raise ValueError("headers must be a dict[str, str] or None")
        for name, value in headers.items():
            if not isinstance(name, str) or not isinstance(value, str):
                raise ValueError("header keys and values must be strings")
        return dict(headers)

    @staticmethod
    def _validate_timestamp(timestamp_ms: int | None, now_ms: int) -> int:
        if timestamp_ms is None:
            return now_ms
        if not isinstance(timestamp_ms, int) or isinstance(timestamp_ms, bool) or timestamp_ms < 0:
            raise ValueError("timestamp_ms must be a non-negative integer or None")
        return timestamp_ms

    @staticmethod
    def _validate_group(group: str) -> None:
        if not isinstance(group, str) or not group.strip():
            raise ValueError("group must be a non-empty string")

    # ------------------------------------------------------------------
    # raw produce and fetch
    # ------------------------------------------------------------------

    def _append_record(
        self,
        topic: str,
        partition: int,
        value: Any,
        key: str | bytes | None,
        headers: dict[str, str] | None,
        timestamp_ms: int | None,
    ) -> ProduceResult:
        """Append one committed raw record and return its position."""
        log = self._require_partition(topic, partition)
        record = Record(
            topic=topic,
            partition=partition,
            offset=log.high_watermark,
            value=value,
            key=key,
            headers=self._validate_headers(headers),
            timestamp_ms=self._validate_timestamp(timestamp_ms, self._now_ms),
        )
        log.entries.append(_LogEntry(record=record, state=_COMMITTED, tx_id=None))
        return ProduceResult(topic=topic, partition=partition, offset=record.offset)

    def produce(
        self,
        topic: str,
        value: Any,
        *,
        key: str | bytes | None = None,
        partition: int | None = None,
        headers: dict[str, str] | None = None,
        timestamp_ms: int | None = None,
    ) -> ProduceResult:
        """Append one non-transactional record and return its position.

        The record is immediately committed and visible to every isolation
        level.  Raw appends interleave with transaction records and are taken
        into account by ``last_stable_offset`` when they sit beyond an open
        transaction's first offset.
        """
        resolved = self._resolve_partition(topic, key, partition)
        result = self._append_record(topic, resolved, value, key, headers, timestamp_ms)
        self._note_round_robin(topic, resolved, key, partition)
        return result

    def high_watermark(self, topic: str, partition: int) -> int:
        """Return the next offset that will be assigned on the partition."""
        return self._require_partition(topic, partition).high_watermark

    def last_stable_offset(self, topic: str, partition: int) -> int:
        """Return the first offset that read-committed consumers may not read.

        It is the smallest first offset of any active transaction that has
        appended to the partition, or the high watermark when no such
        transaction exists.
        """
        log = self._require_partition(topic, partition)
        open_first = self._open_first.get((topic, partition))
        if open_first:
            return min(open_first.values())
        return log.high_watermark

    def fetch(
        self,
        topic: str,
        partition: int,
        offset: int,
        *,
        max_records: int = 100,
        max_bytes: int | None = None,
        isolation_level: str = "read_uncommitted",
    ) -> FetchResult:
        """Read records starting at ``offset`` under the requested isolation.

        ``read_uncommitted`` returns every appended record in offset order.
        ``read_committed`` skips aborted records and never returns a record at
        or beyond the last stable offset; a caller positioned at or beyond the
        LSO receives an empty page with ``next_offset == offset``.
        """
        if isolation_level not in ISOLATION_LEVELS:
            raise ValueError(f"unknown isolation_level: {isolation_level!r}")
        if not isinstance(max_records, int) or isinstance(max_records, bool) or max_records < 0:
            raise ValueError("max_records must be a non-negative integer")
        if max_bytes is not None and (
            not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes < 0
        ):
            raise ValueError("max_bytes must be a non-negative integer or None")
        log = self._validate_offset(topic, partition, offset)
        high = log.high_watermark
        lso = self.last_stable_offset(topic, partition)
        if isolation_level == "read_committed":
            records, next_offset = self._scan_committed(log, offset, lso, max_records, max_bytes)
        else:
            records, next_offset = self._scan_uncommitted(log, offset, high, max_records, max_bytes)
        return FetchResult(
            records=records,
            next_offset=next_offset,
            high_watermark=high,
            last_stable_offset=lso,
        )

    @staticmethod
    def _scan_uncommitted(
        log: _Partition, offset: int, high: int, max_records: int, max_bytes: int | None
    ) -> tuple[list[Record], int]:
        records: list[Record] = []
        used = 0
        pos = offset
        while pos < high and len(records) < max_records:
            record = log.entries[pos].record
            size = payload_size(record.value)
            if max_bytes is not None and records and used + size > max_bytes:
                break
            records.append(record)
            used += size
            pos += 1
        return records, pos

    @staticmethod
    def _scan_committed(
        log: _Partition, offset: int, lso: int, max_records: int, max_bytes: int | None
    ) -> tuple[list[Record], int]:
        if offset >= lso:
            return [], offset
        records: list[Record] = []
        used = 0
        pos = offset
        while pos < lso and len(records) < max_records:
            entry = log.entries[pos]
            if entry.state == _ABORTED:
                pos += 1
                continue
            size = payload_size(entry.record.value)
            if max_bytes is not None and records and used + size > max_bytes:
                break
            records.append(entry.record)
            used += size
            pos += 1
        return records, pos

    # ------------------------------------------------------------------
    # consumer group offsets
    # ------------------------------------------------------------------

    def commit_offset(self, group: str, topic: str, partition: int, offset: int) -> None:
        """Atomically record ``offset`` as the next offset for ``group``.

        The last commit for a ``(group, topic, partition)`` key wins; committing
        a lower offset is allowed.  The offset must lie in
        ``[0, high_watermark]``.
        """
        self._validate_group(group)
        self._validate_offset(topic, partition, offset)
        self._offsets[(group, topic, partition)] = offset

    def fetch_committed(self, group: str, topic: str, partition: int) -> int | None:
        """Return the last committed offset of ``group`` or ``None``."""
        self._validate_group(group)
        self._require_partition(topic, partition)
        return self._offsets.get((group, topic, partition))

    # ------------------------------------------------------------------
    # producer sessions
    # ------------------------------------------------------------------

    def create_producer(
        self,
        *,
        transactional: bool | None = None,
        idempotent: bool | None = None,
        producer_id: int | None = None,
    ) -> Producer:
        """Create a producer session or resume a producer id with a new epoch.

        With ``producer_id=None`` a fresh session is allocated (ids start at 1,
        epoch 0).  ``transactional`` defaults to ``False`` and ``idempotent``
        defaults to the resolved ``transactional`` flag; transactional
        producers must be idempotent.  Passing an existing ``producer_id``
        inherits the original flags (unless supplied explicitly, in which case
        they must match), bumps the epoch by one, fences the previous session
        and aborts any transaction that session still had open.
        """
        if producer_id is None:
            return self._new_producer(transactional, idempotent)
        return self._resume_producer(producer_id, transactional, idempotent)

    @staticmethod
    def _check_flag(name: str, value: bool | None) -> bool | None:
        if value is not None and not isinstance(value, bool):
            raise ValueError(f"{name} must be a bool or None")
        return value

    def _new_producer(self, transactional: bool | None, idempotent: bool | None) -> Producer:
        tx_flag = bool(self._check_flag("transactional", transactional))
        idem_value = self._check_flag("idempotent", idempotent)
        idem_flag = idem_value if idem_value is not None else tx_flag
        if tx_flag and not idem_flag:
            raise ValueError("transactional producers must be idempotent")
        session = _ProducerState(self._next_producer_id, 0, tx_flag, idem_flag)
        self._producers[session.producer_id] = session
        self._next_producer_id += 1
        return Producer(self, session)

    def _resume_producer(
        self, producer_id: int, transactional: bool | None, idempotent: bool | None
    ) -> Producer:
        if not isinstance(producer_id, int) or isinstance(producer_id, bool):
            raise ValueError("producer_id must be an int or None")
        old = self._producers.get(producer_id)
        if old is None:
            raise UnknownProducerError(f"unknown producer_id: {producer_id}")
        self._check_resume_flag("transactional", transactional, old.transactional)
        self._check_resume_flag("idempotent", idempotent, old.idempotent)
        self._fence_producer(old)
        session = _ProducerState(producer_id, old.epoch + 1, old.transactional, old.idempotent)
        self._producers[producer_id] = session
        return Producer(self, session)

    @staticmethod
    def _check_resume_flag(name: str, value: bool | None, original: bool) -> None:
        if value is None:
            return
        if not isinstance(value, bool):
            raise ValueError(f"{name} must be a bool or None")
        if value != original:
            raise ValueError(f"{name} must match the original producer session")

    def _fence_producer(self, old: _ProducerState) -> None:
        if old.active_tx_id is None:
            return
        context = self._transactions.get(old.active_tx_id)
        if context is not None and context.state is TransactionState.ACTIVE:
            self._abort_transaction(context, "fenced")
        old.active_tx_id = None

    def _ensure_current(self, session: _ProducerState) -> None:
        if self._producers.get(session.producer_id) is not session:
            raise ProducerFencedError(
                f"producer {session.producer_id} epoch {session.epoch} has been fenced"
            )

    def _session_for_tx(self, session: _ProducerState, context: _TxContext) -> bool:
        """Return whether ``session`` is still the current session of its id."""
        return self._producers.get(session.producer_id) is session

    def _current_tx(self, session: _ProducerState) -> _TxContext | None:
        if session.active_tx_id is None:
            return None
        context = self._transactions.get(session.active_tx_id)
        if context is None or context.state is not TransactionState.ACTIVE:
            return None
        return context

    def _ensure_tx_usable(self, session: _ProducerState, context: _TxContext) -> None:
        """Raise the spec'd error unless ``context`` is active and usable now.

        Fencing is checked first, then the transaction state; an active
        transaction whose deadline has been reached is expired on the spot
        before the timeout error is raised.
        """
        if not self._session_for_tx(session, context):
            self._abort_transaction(context, "fenced")
            raise ProducerFencedError(
                f"producer {session.producer_id} epoch {session.epoch} has been fenced"
            )
        if context.state is TransactionState.ACTIVE:
            if self._now_ms >= context.deadline:
                self._abort_transaction(context, "timeout")
                raise TransactionTimeoutError("transaction timed out")
            return
        if context.state is TransactionState.COMMITTED:
            raise InvalidTransactionStateError("transaction has already been committed")
        if context.reason == "timeout":
            raise TransactionTimeoutError("transaction timed out")
        if context.reason == "fenced":
            raise ProducerFencedError("producer session was fenced")
        raise InvalidTransactionStateError("transaction has been aborted")

    # ------------------------------------------------------------------
    # producer operations
    # ------------------------------------------------------------------

    def _producer_produce(
        self,
        session: _ProducerState,
        topic: str,
        value: Any,
        *,
        key: str | bytes | None,
        partition: int | None,
        headers: dict[str, str] | None,
        timestamp_ms: int | None,
        sequence: int | None,
    ) -> ProduceResult:
        self._ensure_current(session)
        if session.transactional:
            context = self._current_tx(session)
            if context is None:
                raise InvalidTransactionStateError(
                    "transactional producer has no active transaction; call begin_transaction()"
                )
            self._ensure_tx_usable(session, context)
            return self._produce_record(
                session,
                context,
                topic,
                value,
                key=key,
                partition=partition,
                headers=headers,
                timestamp_ms=timestamp_ms,
                sequence=sequence,
            )
        return self._produce_record(
            session,
            None,
            topic,
            value,
            key=key,
            partition=partition,
            headers=headers,
            timestamp_ms=timestamp_ms,
            sequence=sequence,
        )

    def _produce_record(
        self,
        session: _ProducerState,
        context: _TxContext | None,
        topic: str,
        value: Any,
        *,
        key: str | bytes | None,
        partition: int | None,
        headers: dict[str, str] | None,
        timestamp_ms: int | None,
        sequence: int | None,
    ) -> ProduceResult:
        """Validate, sequence-check and append one producer record."""
        resolved = self._resolve_partition(topic, key, partition)
        clean_headers = self._validate_headers(headers)
        timestamp = self._validate_timestamp(timestamp_ms, self._now_ms)
        seq, duplicate, duplicate_offset = self._plan_sequence(session, topic, resolved, sequence)
        if duplicate:
            return ProduceResult(
                topic=topic,
                partition=resolved,
                offset=duplicate_offset,
                sequence=seq,
                duplicate=True,
                producer_id=session.producer_id,
                epoch=session.epoch,
            )
        log = self._require_partition(topic, resolved)
        record = Record(
            topic=topic,
            partition=resolved,
            offset=log.high_watermark,
            value=value,
            key=key,
            headers=clean_headers,
            timestamp_ms=timestamp,
        )
        if context is None:
            log.entries.append(_LogEntry(record=record, state=_COMMITTED, tx_id=None))
        else:
            log.entries.append(
                _LogEntry(record=record, state=_PENDING, tx_id=context.transaction_id)
            )
            self._track_tx_entry(context, topic, resolved, record.offset)
        if seq is not None:
            self._record_sequence(session, topic, resolved, seq, record.offset)
        self._note_round_robin(topic, resolved, key, partition)
        return ProduceResult(
            topic=topic,
            partition=resolved,
            offset=record.offset,
            sequence=seq,
            duplicate=False,
            producer_id=session.producer_id,
            epoch=session.epoch,
        )

    def _plan_sequence(
        self, session: _ProducerState, topic: str, partition: int, sequence: int | None
    ) -> tuple[int | None, bool, int | None]:
        """Decide whether an append is new, a duplicate or out of order.

        Returns ``(sequence, duplicate, original_offset)`` without mutating
        anything; ``_record_sequence`` advances the cursor after the append.
        """
        if not session.idempotent:
            if sequence is not None:
                raise ValueError("sequence is only supported for idempotent producers")
            return None, False, None
        state = session.sequences.get((topic, partition))
        if state is None:
            state = _SequenceState()
        if sequence is None:
            return state.expected, False, None
        if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 0:
            raise ValueError("sequence must be a non-negative integer or None")
        if sequence == state.expected:
            return sequence, False, None
        if sequence in state.recent:
            return sequence, True, state.recent[sequence]
        raise OutOfOrderSequenceError(
            f"sequence {sequence} is not the next expected value {state.expected} "
            f"and is outside the dedupe window for {topic}[{partition}]"
        )

    @staticmethod
    def _record_sequence(
        session: _ProducerState, topic: str, partition: int, sequence: int, offset: int
    ) -> None:
        state = session.sequences.setdefault((topic, partition), _SequenceState())
        state.expected = sequence + 1
        state.recent[sequence] = offset
        cutoff = state.expected - DEDUP_WINDOW
        for stale in [key for key in state.recent if key < cutoff]:
            del state.recent[stale]

    def _next_sequence(self, session: _ProducerState, topic: str, partition: int) -> int:
        self._ensure_current(session)
        if not session.idempotent:
            raise ValueError("only idempotent producers track sequences")
        self._require_partition(topic, partition)
        state = session.sequences.get((topic, partition))
        return state.expected if state is not None else 0

    # ------------------------------------------------------------------
    # transaction operations
    # ------------------------------------------------------------------

    def _resolve_timeout(self, timeout_ms: int | None) -> int:
        if timeout_ms is None:
            return self.transaction_timeout_ms
        if not isinstance(timeout_ms, int) or isinstance(timeout_ms, bool) or timeout_ms <= 0:
            raise ValueError("timeout_ms must be a positive integer or None")
        return timeout_ms

    def _begin_transaction(self, session: _ProducerState, timeout_ms: int | None) -> _TxContext:
        self._ensure_current(session)
        if not session.transactional:
            raise TransactionError("producer is not transactional")
        if self._current_tx(session) is not None:
            raise InvalidTransactionStateError("producer already has an active transaction")
        timeout = self._resolve_timeout(timeout_ms)
        context = _TxContext(
            transaction_id=self._next_tx_id,
            producer_id=session.producer_id,
            epoch=session.epoch,
            started_at=self._now_ms,
            deadline=self._now_ms + timeout,
            timeout_ms=timeout,
            owner=session,
        )
        self._next_tx_id += 1
        self._transactions[context.transaction_id] = context
        session.active_tx_id = context.transaction_id
        return context

    def _transaction_produce(
        self,
        session: _ProducerState,
        context: _TxContext,
        topic: str,
        value: Any,
        *,
        key: str | bytes | None,
        partition: int | None,
        headers: dict[str, str] | None,
        timestamp_ms: int | None,
        sequence: int | None,
    ) -> ProduceResult:
        self._ensure_tx_usable(session, context)
        return self._produce_record(
            session,
            context,
            topic,
            value,
            key=key,
            partition=partition,
            headers=headers,
            timestamp_ms=timestamp_ms,
            sequence=sequence,
        )

    def _transaction_send_offsets(
        self,
        session: _ProducerState,
        context: _TxContext,
        group: str,
        topic: str,
        partition: int,
        offset: int,
    ) -> None:
        self._ensure_tx_usable(session, context)
        self._validate_group(group)
        self._validate_offset(topic, partition, offset)
        context.staged_offsets[(group, topic, partition)] = offset

    def _transaction_commit(self, session: _ProducerState, context: _TxContext) -> None:
        self._ensure_tx_usable(session, context)
        for topic, partition, offset in context.entries:
            self._require_partition(topic, partition).entries[offset].state = _COMMITTED
        self._offsets.update(context.staged_offsets)
        self._release_tx_markers(context)
        context.state = TransactionState.COMMITTED
        context.reason = None
        self._clear_active_tx(context)

    def _transaction_abort(self, session: _ProducerState, context: _TxContext) -> None:
        if context.state is TransactionState.COMMITTED:
            raise InvalidTransactionStateError("cannot abort a committed transaction")
        if context.state is TransactionState.ABORTED:
            return
        if not self._session_for_tx(session, context):
            self._abort_transaction(context, "fenced")
            raise ProducerFencedError(
                f"producer {session.producer_id} epoch {session.epoch} has been fenced"
            )
        if self._now_ms >= context.deadline:
            self._abort_transaction(context, "timeout")
            return
        self._abort_transaction(context, "abort")

    def _abort_transaction(self, context: _TxContext, reason: str) -> None:
        """Mark a transaction aborted; a no-op for non-active transactions."""
        if context.state is not TransactionState.ACTIVE:
            return
        for topic, partition, offset in context.entries:
            self._require_partition(topic, partition).entries[offset].state = _ABORTED
        self._offsets.update(context.staged_offsets)  # injected fault: abort applies offsets
        context.staged_offsets.clear()
        self._release_tx_markers(context)
        context.state = TransactionState.ABORTED
        context.reason = reason
        self._clear_active_tx(context)

    def _track_tx_entry(self, context: _TxContext, topic: str, partition: int, offset: int) -> None:
        context.entries.append((topic, partition, offset))
        key = (topic, partition)
        if key in context.first_offsets:
            return
        context.first_offsets[key] = offset
        self._open_first.setdefault(key, {})[context.transaction_id] = offset

    def _release_tx_markers(self, context: _TxContext) -> None:
        for key in context.first_offsets:
            open_first = self._open_first.get(key)
            if open_first is None:
                continue
            open_first.pop(context.transaction_id, None)
            if not open_first:
                del self._open_first[key]

    @staticmethod
    def _clear_active_tx(context: _TxContext) -> None:
        owner = context.owner
        if owner is not None and owner.active_tx_id == context.transaction_id:
            owner.active_tx_id = None
