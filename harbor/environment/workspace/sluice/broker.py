"""Sluice broker: topics, partitioned logs, offset commits and the broker clock.

The broker is an in-process, single-threaded, append-only log service.  This
module implements the baseline (non-transactional) behaviour.  Transactional
messaging -- idempotent producers, transactions, ``read_committed`` isolation,
last stable offsets and atomic offset commits -- is specified in
``docs/SPEC.md`` and is not implemented yet.
"""

from __future__ import annotations

import zlib
from typing import Any

from .errors import (
    OffsetOutOfRangeError,
    TopicExistsError,
    UnknownPartitionError,
    UnknownTopicError,
)
from .model import FetchResult, ProduceResult, Record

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
    """In-memory append-only log for one partition."""

    def __init__(self) -> None:
        self.records: list[Record] = []

    @property
    def high_watermark(self) -> int:
        """Next offset that will be assigned by an append."""
        return len(self.records)


class Broker:
    """An in-process partitioned message broker.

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

    # ------------------------------------------------------------------
    # clock
    # ------------------------------------------------------------------

    @property
    def now_ms(self) -> int:
        """Current value of the deterministic broker clock."""
        return self._now_ms

    def advance_time(self, ms: int) -> int:
        """Advance the broker clock by ``ms`` milliseconds and return ``now_ms``.

        ``ms`` must be a non-negative integer.  In the baseline the clock only
        tells time; transactional implementations must also expire transactions
        whose deadline has been reached.
        """
        if not isinstance(ms, int) or isinstance(ms, bool) or ms < 0:
            raise ValueError("ms must be a non-negative integer")
        self._now_ms += ms
        return self._now_ms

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
    # internal lookups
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

    def _append_record(
        self,
        topic: str,
        partition: int,
        value: Any,
        key: str | bytes | None,
        headers: dict[str, str] | None,
        timestamp_ms: int | None,
    ) -> ProduceResult:
        """Append one committed record and return its position."""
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
        log.records.append(record)
        return ProduceResult(topic=topic, partition=partition, offset=record.offset)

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
        resolved = self._resolve_partition(topic, key, partition)
        result = self._append_record(topic, resolved, value, key, headers, timestamp_ms)
        self._note_round_robin(topic, resolved, key, partition)
        return result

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

        ``read_uncommitted`` returns every appended record in offset order.
        ``read_committed`` -- which must skip aborted records and never return
        records at or beyond the last stable offset -- is not implemented in
        the baseline and raises ``NotImplementedError``.
        """
        if isolation_level not in ISOLATION_LEVELS:
            raise ValueError(f"unknown isolation_level: {isolation_level!r}")
        if isolation_level == "read_committed":
            raise NotImplementedError("read_committed isolation is not implemented yet")
        if not isinstance(max_records, int) or isinstance(max_records, bool) or max_records < 0:
            raise ValueError("max_records must be a non-negative integer")
        if max_bytes is not None and (
            not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes < 0
        ):
            raise ValueError("max_bytes must be a non-negative integer or None")
        log = self._validate_offset(topic, partition, offset)
        high = log.high_watermark
        records: list[Record] = []
        used = 0
        pos = offset
        while pos < high and len(records) < max_records:
            record = log.records[pos]
            size = payload_size(record.value)
            if max_bytes is not None and records and used + size > max_bytes:
                break
            records.append(record)
            used += size
            pos += 1
        return FetchResult(
            records=records,
            next_offset=pos,
            high_watermark=high,
            last_stable_offset=high,
        )

    # ------------------------------------------------------------------
    # consumer group offsets
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_group(group: str) -> None:
        if not isinstance(group, str) or not group.strip():
            raise ValueError("group must be a non-empty string")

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
    # transactional messaging (to be implemented)
    # ------------------------------------------------------------------

    def last_stable_offset(self, topic: str, partition: int) -> int:
        """Return the first offset that read-committed consumers may not read.

        In the baseline there are no transactions, so this equals the high
        watermark.  With open transactions it must be the smallest first
        offset of any open transaction on the partition.
        """
        return self._require_partition(topic, partition).high_watermark

    def high_watermark(self, topic: str, partition: int) -> int:
        """Return the next offset that will be assigned on the partition."""
        return self._require_partition(topic, partition).high_watermark

    def create_producer(
        self,
        *,
        transactional: bool | None = None,
        idempotent: bool | None = None,
        producer_id: int | None = None,
    ) -> Any:
        """Create a producer session (see ``docs/SPEC.md``).

        Not implemented in the baseline: idempotent producers, transactions and
        producer epoch fencing are the feature to build.
        """
        raise NotImplementedError("producer sessions are not implemented yet")
