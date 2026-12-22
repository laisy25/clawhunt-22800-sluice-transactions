"""Sluice broker: topics, partitioned logs, offsets, producers and transactions.

The broker is an in-process, single-threaded, append-only log service.  It owns
a deterministic clock, idempotent and transactional producer sessions, atomic
multi-partition transactions, staged consumer-group offsets and the
last-stable-offset bookkeeping used by ``read_committed`` fetches.
"""

from __future__ import annotations

import zlib
from typing import Any

from .errors import (
    OffsetOutOfRangeError,
    TopicExistsError,
    UnknownPartitionError,
    UnknownProducerError,
    UnknownTopicError,
)
from .model import FetchResult, ProduceResult, Record, TransactionState
from .transaction import Producer, Transaction

DEFAULT_TRANSACTION_TIMEOUT_MS = 60_000
ISOLATION_LEVELS = ("read_uncommitted", "read_committed")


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


class _Partition:
    """In-memory append-only log plus per-record visibility states."""

    def __init__(self) -> None:
        """Initialise an empty partition."""
        self.records: list[Record] = []
        self.states: list[str] = []
        self.open_transactions: dict[int, int] = {}

    @property
    def high_watermark(self) -> int:
        """Next offset that will be assigned by an append."""
        return len(self.records)

    @property
    def last_stable_offset(self) -> int:
        """Smallest first offset of open transactions, or the high watermark."""
        if not self.open_transactions:
            return len(self.records)
        return min(self.open_transactions.values())

    def append(self, record: Record, state: str) -> int:
        """Append ``record`` with visibility ``state`` and return its offset."""
        offset = len(self.records)
        self.records.append(record)
        self.states.append(state)
        return offset

    def set_state(self, offset: int, state: str) -> None:
        """Set the visibility state of the record stored at ``offset``."""
        self.states[offset] = state

    def state_at(self, offset: int) -> str:
        """Return the visibility state of the record stored at ``offset``."""
        return self.states[offset]


class Broker:
    """An in-process partitioned message broker.

    ``transaction_timeout_ms`` is the default lifetime of transactions created
    with ``Producer.begin_transaction(timeout_ms=None)``.  The broker owns a
    monotonic fake clock (``now_ms``) that only moves when ``advance_time`` is
    called, so tests are deterministic.
    """

    def __init__(self, transaction_timeout_ms: int = DEFAULT_TRANSACTION_TIMEOUT_MS) -> None:
        """Create an empty broker with the given default transaction lifetime."""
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
        self._producers: dict[int, Producer] = {}
        self._next_producer_id = 1
        self._active_transactions: dict[int, Transaction] = {}
        self._next_transaction_id = 1

    # ------------------------------------------------------------------
    # clock
    # ------------------------------------------------------------------

    @property
    def now_ms(self) -> int:
        """Current value of the deterministic broker clock."""
        return self._now_ms

    def advance_time(self, ms: int) -> int:
        """Advance the broker clock by ``ms`` milliseconds and return ``now_ms``.

        ``ms`` must be a non-negative integer.  After moving the clock, every
        active transaction whose deadline has been reached is aborted with
        reason "timeout" in ascending transaction-id order.
        """
        if not isinstance(ms, int) or isinstance(ms, bool) or ms < 0:
            raise ValueError("ms must be a non-negative integer")
        self._now_ms += ms
        self._expire_transactions()
        return self._now_ms

    def _expire_transactions(self) -> None:
        """Abort every active transaction whose deadline is at or before ``now_ms``."""
        ordered = sorted(self._active_transactions.values(), key=lambda tx: tx.transaction_id)
        for transaction in ordered:
            if transaction._expired_at(self._now_ms):
                transaction._abort("timeout")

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

    def _current_producer(self, producer_id: int) -> Producer | None:
        """Return the current session for ``producer_id``, or ``None``."""
        return self._producers.get(producer_id)

    def _target_partition(
        self, topic: str, key: str | bytes | None, partition: int | None
    ) -> tuple[int, bool]:
        """Resolve the target partition without mutating the round-robin counter.

        An explicit partition wins; otherwise a key is hashed with CRC32; a
        record without key or partition goes to the next partition of the
        topic's round-robin counter.  The returned flag tells the caller to
        advance that counter once the append actually happens.
        """
        count = len(self._require_topic(topic))
        if partition is not None:
            self._require_partition(topic, partition)
            if key is not None and not isinstance(key, (str, bytes)):
                raise ValueError("key must be str, bytes or None")
            return partition, False
        if key is not None:
            if not isinstance(key, (str, bytes)):
                raise ValueError("key must be str, bytes or None")
            return zlib.crc32(_key_bytes(key)) % count, False
        return self._round_robin.get(topic, 0) % count, True

    def _advance_round_robin(self, topic: str) -> None:
        """Advance the round-robin counter of ``topic`` after an append."""
        count = len(self._require_topic(topic))
        self._round_robin[topic] = (self._round_robin.get(topic, 0) + 1) % count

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
        """Validate and copy optional record headers."""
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
        """Resolve the timestamp of a record, defaulting to the broker clock."""
        if timestamp_ms is None:
            return now_ms
        if not isinstance(timestamp_ms, int) or isinstance(timestamp_ms, bool) or timestamp_ms < 0:
            raise ValueError("timestamp_ms must be a non-negative integer or None")
        return timestamp_ms

    @staticmethod
    def _validate_group(group: str) -> None:
        """Validate a consumer-group name."""
        if not isinstance(group, str) or not group.strip():
            raise ValueError("group must be a non-empty string")

    def _resolve_timeout(self, timeout_ms: int | None) -> int:
        """Validate an optional transaction timeout and return the effective value."""
        if timeout_ms is None:
            return self.transaction_timeout_ms
        if not isinstance(timeout_ms, int) or isinstance(timeout_ms, bool) or timeout_ms <= 0:
            raise ValueError("timeout_ms must be a positive integer or None")
        return timeout_ms

    def _append_record(
        self,
        topic: str,
        partition: int,
        value: Any,
        key: str | bytes | None,
        headers: dict[str, str],
        timestamp_ms: int,
        owner: Transaction | None = None,
    ) -> int:
        """Append one record and return its offset.

        ``headers`` and ``timestamp_ms`` must already be validated.  A record
        without an ``owner`` is committed immediately; otherwise it is pending
        in the owner transaction and becomes that transaction's first record
        on the partition when it is the first one appended there.
        """
        log = self._require_partition(topic, partition)
        offset = log.high_watermark
        record = Record(
            topic=topic,
            partition=partition,
            offset=offset,
            value=value,
            key=key,
            headers=headers,
            timestamp_ms=timestamp_ms,
        )
        if owner is None:
            log.append(record, "committed")
            return offset
        log.append(record, "pending")
        owner._note_record(topic, partition, offset)
        if owner.transaction_id not in log.open_transactions:
            log.open_transactions[owner.transaction_id] = offset
        return offset

    # ------------------------------------------------------------------
    # produce / fetch
    # ------------------------------------------------------------------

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
        level.  See ``docs/SPEC.md`` for partition resolution and validation.
        """
        target, used_round_robin = self._target_partition(topic, key, partition)
        clean_headers = self._validate_headers(headers)
        stamp = self._validate_timestamp(timestamp_ms, self._now_ms)
        offset = self._append_record(topic, target, value, key, clean_headers, stamp)
        if used_round_robin:
            self._advance_round_robin(topic)
        return ProduceResult(topic=topic, partition=target, offset=offset)

    def _produce_for_session(
        self,
        producer: Producer,
        owner: Transaction | None,
        *,
        topic: str,
        value: Any,
        key: str | bytes | None,
        partition: int | None,
        headers: dict[str, str] | None,
        timestamp_ms: int | None,
        sequence: int | None,
    ) -> ProduceResult:
        """Append one record for a producer session, applying idempotence rules.

        ``owner`` is the active transaction when the record must become
        pending, or ``None`` for an immediately committed append.  The caller
        has already performed the producer fencing and transaction state checks.
        """
        target, used_round_robin = self._target_partition(topic, key, partition)
        clean_headers = self._validate_headers(headers)
        stamp = self._validate_timestamp(timestamp_ms, self._now_ms)
        accepted_sequence: int | None = None
        if producer.idempotent:
            accepted_sequence, duplicate_offset = producer._plan_sequence(topic, target, sequence)
            if duplicate_offset is not None:
                return ProduceResult(
                    topic=topic,
                    partition=target,
                    offset=duplicate_offset,
                    sequence=accepted_sequence,
                    duplicate=True,
                    producer_id=producer.producer_id,
                    epoch=producer.epoch,
                )
        elif sequence is not None:
            raise ValueError("sequence is only supported for idempotent producers")
        offset = self._append_record(topic, target, value, key, clean_headers, stamp, owner)
        if accepted_sequence is not None:
            producer._record_sequence(topic, target, accepted_sequence, offset)
        if used_round_robin:
            self._advance_round_robin(topic)
        return ProduceResult(
            topic=topic,
            partition=target,
            offset=offset,
            sequence=accepted_sequence,
            producer_id=producer.producer_id,
            epoch=producer.epoch,
        )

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
        """Read records starting at ``offset``.

        ``read_uncommitted`` returns every appended record in offset order,
        including pending and aborted ones.  ``read_committed`` returns only
        committed records below the last stable offset, skipping aborted
        records without charging the byte budget for them.  The offset is
        validated against the high watermark for both isolation levels.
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
        lso = log.last_stable_offset
        if isolation_level == "read_uncommitted":
            records, position = self._scan_uncommitted(log, offset, high, max_records, max_bytes)
        else:
            records, position = self._scan_committed(log, offset, lso, max_records, max_bytes)
        return FetchResult(
            records=records,
            next_offset=position,
            high_watermark=high,
            last_stable_offset=lso,
        )

    @staticmethod
    def _scan_uncommitted(
        log: _Partition,
        offset: int,
        high: int,
        max_records: int,
        max_bytes: int | None,
    ) -> tuple[list[Record], int]:
        """Collect records from ``offset`` in offset order under the fetch limits."""
        records: list[Record] = []
        used = 0
        position = offset
        while position < high and len(records) < max_records:
            record = log.records[position]
            size = payload_size(record.value)
            if max_bytes is not None and records and used + size > max_bytes:
                break
            records.append(record)
            used += size
            position += 1
        return records, position

    @staticmethod
    def _scan_committed(
        log: _Partition,
        offset: int,
        lso: int,
        max_records: int,
        max_bytes: int | None,
    ) -> tuple[list[Record], int]:
        """Collect committed records below ``lso``, skipping aborted offsets."""
        records: list[Record] = []
        used = 0
        position = offset
        while position < lso and len(records) < max_records:
            if log.state_at(position) != "committed":
                position += 1
                continue
            record = log.records[position]
            size = payload_size(record.value)
            if max_bytes is not None and records and used + size > max_bytes:
                break
            records.append(record)
            used += size
            position += 1
        return records, position

    # ------------------------------------------------------------------
    # consumer group offsets
    # ------------------------------------------------------------------

    def commit_offset(self, group: str, topic: str, partition: int, offset: int) -> None:
        """Atomically record ``offset`` as the next offset for ``group``.

        The last commit for a ``(group, topic, partition)`` key wins.  The
        offset must lie in ``[0, high_watermark]``.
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
    # transactional messaging
    # ------------------------------------------------------------------

    def last_stable_offset(self, topic: str, partition: int) -> int:
        """Return the first offset that read-committed consumers may not read.

        The value is the smallest first offset among active transactions that
        have appended to the partition, or the high watermark when none has.
        """
        return self._require_partition(topic, partition).last_stable_offset

    def high_watermark(self, topic: str, partition: int) -> int:
        """Return the next offset that will be assigned on the partition."""
        return self._require_partition(topic, partition).high_watermark

    def create_producer(
        self,
        *,
        transactional: bool | None = None,
        idempotent: bool | None = None,
        producer_id: int | None = None,
    ) -> Producer:
        """Create a new producer session or resume an existing producer id.

        With ``producer_id=None`` a fresh session is allocated: the next id
        starting at 1 and epoch 0.  ``transactional`` defaults to ``False`` and
        ``idempotent`` defaults to the resolved ``transactional`` value; a
        transactional producer must be idempotent.  Resuming an existing
        ``producer_id`` bumps its epoch, fences the previous session (aborting
        any transaction it still has open) and requires explicit flags to match
        the original session.
        """
        if producer_id is None:
            return self._create_new_producer(transactional, idempotent)
        return self._resume_producer(producer_id, transactional, idempotent)

    def _create_new_producer(
        self, transactional: bool | None, idempotent: bool | None
    ) -> Producer:
        """Allocate a fresh producer id and an epoch-0 session."""
        if transactional is not None and not isinstance(transactional, bool):
            raise ValueError("transactional must be a bool or None")
        if idempotent is not None and not isinstance(idempotent, bool):
            raise ValueError("idempotent must be a bool or None")
        is_transactional = transactional is True
        is_idempotent = is_transactional if idempotent is None else idempotent
        if is_transactional and not is_idempotent:
            raise ValueError("transactional producers must be idempotent")
        producer_id = self._next_producer_id
        self._next_producer_id += 1
        producer = Producer(
            broker=self,
            producer_id=producer_id,
            epoch=0,
            transactional=is_transactional,
            idempotent=is_idempotent,
        )
        self._producers[producer_id] = producer
        return producer

    def _resume_producer(
        self, producer_id: int, transactional: bool | None, idempotent: bool | None
    ) -> Producer:
        """Bump a producer's epoch, fence its previous session and return the new one."""
        if not isinstance(producer_id, int) or isinstance(producer_id, bool):
            raise ValueError("producer_id must be an integer or None")
        current = self._producers.get(producer_id)
        if current is None:
            raise UnknownProducerError(f"unknown producer: {producer_id}")
        if transactional is not None:
            if not isinstance(transactional, bool):
                raise ValueError("transactional must be a bool or None")
            if transactional != current.transactional:
                raise ValueError("transactional flag does not match the original session")
        if idempotent is not None:
            if not isinstance(idempotent, bool):
                raise ValueError("idempotent must be a bool or None")
            if idempotent != current.idempotent:
                raise ValueError("idempotent flag does not match the original session")
        producer = Producer(
            broker=self,
            producer_id=producer_id,
            epoch=current.epoch + 1,
            transactional=current.transactional,
            idempotent=current.idempotent,
        )
        self._producers[producer_id] = producer
        current._fence()
        return producer

    def _begin_transaction(self, producer: Producer, timeout_ms: int) -> Transaction:
        """Create and register an active transaction for ``producer``."""
        transaction_id = self._next_transaction_id
        self._next_transaction_id += 1
        transaction = Transaction(
            broker=self,
            producer=producer,
            transaction_id=transaction_id,
            timeout_ms=timeout_ms,
        )
        producer._active_tx = transaction
        self._active_transactions[transaction_id] = transaction
        return transaction

    def _commit_transaction(self, transaction: Transaction) -> None:
        """Commit a transaction: expose its records and apply its staged offsets."""
        self._settle_records(transaction, "committed")
        for (group, topic, partition), offset in transaction._staged_offsets.items():
            self._offsets[(group, topic, partition)] = offset
        self._active_transactions.pop(transaction.transaction_id, None)
        transaction._mark_closed(TransactionState.COMMITTED, None)

    def _abort_transaction(self, transaction: Transaction, reason: str) -> None:
        """Abort a transaction: hide its records and discard its staged offsets."""
        if transaction.state is not TransactionState.ACTIVE:
            return
        self._settle_records(transaction, "aborted")
        self._active_transactions.pop(transaction.transaction_id, None)
        transaction._mark_closed(TransactionState.ABORTED, reason)

    def _settle_records(self, transaction: Transaction, state: str) -> None:
        """Set the final visibility state of pending records and release markers."""
        for topic, partition, offset in transaction._pending:
            log = self._require_partition(topic, partition)
            log.set_state(offset, state)
            log.open_transactions.pop(transaction.transaction_id, None)
