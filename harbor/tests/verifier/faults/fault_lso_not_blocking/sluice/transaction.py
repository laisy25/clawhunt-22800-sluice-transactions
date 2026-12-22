"""Producer sessions and transactions for the Sluice broker.

The public classes ``Producer`` and ``Transaction`` are thin façades: every
rule of ``docs/SPEC.md`` section 3 is enforced by the broker so that the
in-memory log, the producer registry and the open-transaction index stay in
sync under one lock-free (single-threaded) critical section.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .errors import (
    InvalidTransactionStateError,
    ProducerFencedError,
    TransactionError,
    TransactionTimeoutError,
)
from .model import ProduceResult, TransactionState

if TYPE_CHECKING:  # pragma: no cover - imports used for type checkers only
    from .broker import Broker

#: Number of most recent accepted sequences that an idempotent producer may
#: replay as duplicates.
DEDUP_WINDOW = 5


@dataclass
class _SequenceState:
    """Per-partition sequence cursor and dedupe cache of one producer session."""

    expected: int = 0
    recent: dict[int, int] = field(default_factory=dict)


@dataclass
class _ProducerState:
    """Broker-side state of one producer session ``(producer_id, epoch)``."""

    producer_id: int
    epoch: int
    transactional: bool
    idempotent: bool
    sequences: dict[tuple[str, int], _SequenceState] = field(default_factory=dict)
    active_tx_id: int | None = None


@dataclass
class _TxContext:
    """Broker-side state of one transaction."""

    transaction_id: int
    producer_id: int
    epoch: int
    started_at: int
    deadline: int
    timeout_ms: int
    state: TransactionState = TransactionState.ACTIVE
    reason: str | None = None
    entries: list[tuple[str, int, int]] = field(default_factory=list)
    staged_offsets: dict[tuple[str, str, int], int] = field(default_factory=dict)
    first_offsets: dict[tuple[str, int], int] = field(default_factory=dict)
    owner: _ProducerState | None = None


class Producer:
    """A producer session identified by ``(producer_id, epoch)``.

    Sessions are created through ``Broker.create_producer``; do not construct
    them directly.  Idempotent sessions track one sequence per partition and
    transactional sessions open transactions with ``begin_transaction()``.
    Resuming a ``producer_id`` fences the previous session.
    """

    def __init__(self, broker: Broker, session: _ProducerState) -> None:
        self._broker = broker
        self._session = session

    @property
    def producer_id(self) -> int:
        """Broker-assigned producer id, stable across epoch takeovers."""
        return self._session.producer_id

    @property
    def epoch(self) -> int:
        """Epoch of this session; increases by one on every takeover."""
        return self._session.epoch

    @property
    def transactional(self) -> bool:
        """Whether this session may open transactions."""
        return self._session.transactional

    @property
    def idempotent(self) -> bool:
        """Whether this session deduplicates replayed sequence numbers."""
        return self._session.idempotent

    def produce(
        self,
        topic: str,
        value: Any,
        *,
        key: str | bytes | None = None,
        partition: int | None = None,
        headers: dict[str, str] | None = None,
        timestamp_ms: int | None = None,
        sequence: int | None = None,
    ) -> ProduceResult:
        """Append one record outside a transaction.

        Non-transactional producers append a committed record immediately.
        A transactional producer appends inside its currently active
        transaction and raises ``InvalidTransactionStateError`` when none is
        open.  Idempotent producers apply the sequence and dedupe rules.
        """
        return self._broker._producer_produce(
            self._session,
            topic,
            value,
            key=key,
            partition=partition,
            headers=headers,
            timestamp_ms=timestamp_ms,
            sequence=sequence,
        )

    def begin_transaction(self, *, timeout_ms: int | None = None) -> Transaction:
        """Open a transaction for this transactional producer.

        ``timeout_ms=None`` uses ``broker.transaction_timeout_ms``; an explicit
        timeout must be a positive integer.  Only one transaction may be active
        per producer at a time.
        """
        context = self._broker._begin_transaction(self._session, timeout_ms=timeout_ms)
        return Transaction(self._broker, self, context)

    def next_sequence(self, topic: str, partition: int) -> int:
        """Return the next expected sequence for an idempotent producer."""
        return self._broker._next_sequence(self._session, topic, partition)


class Transaction:
    """A single producer transaction.

    Appends are pending until ``commit()`` and become visible atomically
    together with the offsets staged through ``send_offsets``.  ``abort()``,
    a timeout or fencing makes every pending record aborted and discards the
    staged offsets.  Obtain instances from ``Producer.begin_transaction()``.
    """

    def __init__(self, broker: Broker, producer: Producer, context: _TxContext) -> None:
        self._broker = broker
        self._producer = producer
        self._context = context

    @property
    def transaction_id(self) -> int:
        """Broker-assigned transaction id, unique and increasing from 1."""
        return self._context.transaction_id

    @property
    def state(self) -> TransactionState:
        """Current lifecycle state: ``active``, ``committed`` or ``aborted``."""
        return self._context.state

    def produce(
        self,
        topic: str,
        value: Any,
        *,
        key: str | bytes | None = None,
        partition: int | None = None,
        headers: dict[str, str] | None = None,
        timestamp_ms: int | None = None,
        sequence: int | None = None,
    ) -> ProduceResult:
        """Append a pending record to this transaction and return its position."""
        return self._broker._transaction_produce(
            self._producer._session,
            self._context,
            topic,
            value,
            key=key,
            partition=partition,
            headers=headers,
            timestamp_ms=timestamp_ms,
            sequence=sequence,
        )

    def send_offsets(self, group: str, topic: str, partition: int, offset: int) -> None:
        """Stage a consumer-group offset commit to be applied on ``commit()``.

        The offset is validated at call time; staging the same
        ``(group, topic, partition)`` again replaces the earlier value.
        """
        self._broker._transaction_send_offsets(
            self._producer._session, self._context, group, topic, partition, offset
        )

    def commit(self) -> None:
        """Commit every pending record and staged offset of this transaction."""
        self._broker._transaction_commit(self._producer._session, self._context)

    def abort(self) -> None:
        """Abort this transaction; idempotent once the transaction is aborted."""
        self._broker._transaction_abort(self._producer._session, self._context)

    def __repr__(self) -> str:
        return (
            f"Transaction(id={self.transaction_id}, state={self.state.value!r}, "
            f"producer_id={self._producer.producer_id}, epoch={self._producer.epoch})"
        )


__all__ = [
    "DEDUP_WINDOW",
    "InvalidTransactionStateError",
    "Producer",
    "ProducerFencedError",
    "Transaction",
    "TransactionError",
    "TransactionTimeoutError",
]
