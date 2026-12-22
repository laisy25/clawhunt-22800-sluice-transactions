"""Producer sessions and transactions for Sluice.

``Producer`` tracks per-partition sequence numbers for idempotent appends and
owns at most one active ``Transaction``.  ``Transaction`` buffers pending
records and staged consumer-group offsets; ``commit()`` applies them atomically
through the broker while ``abort()``, timeouts and epoch fencing discard them.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .errors import (
    InvalidTransactionStateError,
    OutOfOrderSequenceError,
    ProducerFencedError,
    TransactionError,
    TransactionTimeoutError,
)
from .model import ProduceResult, TransactionState

if TYPE_CHECKING:
    from .broker import Broker

#: Number of most recent accepted sequences that an idempotent producer may
#: replay as duplicates.  Fixed by the specification.
DEDUP_WINDOW = 5


class _SequenceState:
    """Next expected sequence and recent accepted offsets for one partition."""

    def __init__(self) -> None:
        """Initialise an empty sequence tracker."""
        self.expected: int = 0
        self.recent: dict[int, int] = {}


class Transaction:
    """A single producer transaction.

    A transaction groups appends across topics/partitions together with staged
    consumer-group offset commits.  ``commit()`` makes all of them visible
    atomically; ``abort()`` (or a timeout, or producer fencing) makes none of
    them visible.
    """

    transaction_id: int
    state: TransactionState

    def __init__(
        self,
        broker: Broker,
        producer: Producer,
        transaction_id: int,
        timeout_ms: int,
    ) -> None:
        """Create an active transaction; use ``Producer.begin_transaction``."""
        self._broker = broker
        self._producer = producer
        self._deadline = broker.now_ms + timeout_ms
        self._pending: list[tuple[str, int, int]] = []
        self._staged_offsets: dict[tuple[str, str, int], int] = {}
        self._abort_reason: str | None = None
        self.transaction_id = transaction_id
        self.state = TransactionState.ACTIVE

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
        """Append a pending record to this transaction.

        The record consumes an offset and advances the high watermark at once
        but stays hidden from ``read_committed`` fetches until ``commit()``.
        Validation and idempotence handling match ``Broker.produce`` and the
        producer sequence rules.
        """
        self._ensure_writable()
        return self._broker._produce_for_session(
            self._producer,
            self,
            topic=topic,
            value=value,
            key=key,
            partition=partition,
            headers=headers,
            timestamp_ms=timestamp_ms,
            sequence=sequence,
        )

    def send_offsets(self, group: str, topic: str, partition: int, offset: int) -> None:
        """Stage a consumer-group offset commit to be applied on ``commit()``.

        Validation matches ``Broker.commit_offset`` at call time.  Staging the
        same ``(group, topic, partition)`` again replaces the earlier value and
        staged offsets stay invisible to ``fetch_committed`` until commit.
        """
        self._ensure_writable()
        self._broker._validate_group(group)
        self._broker._validate_offset(topic, partition, offset)
        self._staged_offsets[(group, topic, partition)] = offset

    def commit(self) -> None:
        """Commit every pending record and staged offset of this transaction.

        Pending records become visible to ``read_committed`` and staged offsets
        become effective together.  A transaction aborted by timeout raises
        ``TransactionTimeoutError``; one on a fenced producer raises
        ``ProducerFencedError``; an already committed or explicitly aborted
        transaction raises ``InvalidTransactionStateError``.
        """
        self._ensure_writable()
        self._broker._commit_transaction(self)

    def abort(self) -> None:
        """Abort this transaction; idempotent once the transaction is aborted.

        Pending records become hidden from ``read_committed`` and staged
        offsets are discarded.  Aborting a committed transaction raises
        ``InvalidTransactionStateError``.
        """
        if self.state is TransactionState.ABORTED:
            return
        if self.state is TransactionState.COMMITTED:
            raise InvalidTransactionStateError(
                f"transaction {self.transaction_id} is committed"
            )
        if not self._producer._is_current():
            self._abort("fenced")
            return
        self._abort("explicit")

    def _ensure_writable(self) -> None:
        """Raise if this transaction cannot be written to or committed right now.

        Fencing is detected first, then the recorded terminal state, then an
        overdue deadline (which aborts the transaction with reason "timeout").
        """
        if not self._producer._is_current():
            if self.state is TransactionState.ACTIVE:
                self._abort("fenced")
            raise ProducerFencedError(f"producer {self._producer.producer_id} is fenced")
        self._raise_finished_state()
        if self._expired_at(self._broker.now_ms):
            self._abort("timeout")
            raise TransactionTimeoutError(f"transaction {self.transaction_id} timed out")

    def _raise_finished_state(self) -> None:
        """Raise the error recorded for a finished transaction, if it finished."""
        if self.state is TransactionState.COMMITTED:
            raise InvalidTransactionStateError(f"transaction {self.transaction_id} is committed")
        if self.state is not TransactionState.ABORTED:
            return
        if self._abort_reason == "timeout":
            raise TransactionTimeoutError(f"transaction {self.transaction_id} timed out")
        if self._abort_reason == "fenced":
            raise ProducerFencedError(f"transaction {self.transaction_id} was fenced")
        raise InvalidTransactionStateError(f"transaction {self.transaction_id} was aborted")

    def _expired_at(self, now_ms: int) -> bool:
        """Return whether this transaction's deadline has been reached."""
        return self._deadline <= now_ms

    def _note_record(self, topic: str, partition: int, offset: int) -> None:
        """Remember a pending record appended by this transaction."""
        self._pending.append((topic, partition, offset))

    def _abort(self, reason: str) -> None:
        """Abort this transaction if it is still active."""
        if self.state is TransactionState.ACTIVE:
            self._broker._abort_transaction(self, reason)

    def _mark_closed(self, state: TransactionState, reason: str | None) -> None:
        """Record the terminal state, drop buffered entries and release the producer."""
        self._pending.clear()
        self._staged_offsets.clear()
        self.state = state
        self._abort_reason = reason
        self._producer._release_transaction(self)


class Producer:
    """A producer session identified by ``(producer_id, epoch)``.

    Idempotent producers track one sequence per partition; transactional
    producers additionally open transactions with ``begin_transaction()``.
    Resuming a ``producer_id`` bumps its epoch, fences the previous session and
    aborts any transaction it still had open.
    """

    producer_id: int
    epoch: int
    transactional: bool
    idempotent: bool

    def __init__(
        self,
        broker: Broker,
        producer_id: int,
        epoch: int,
        *,
        transactional: bool,
        idempotent: bool,
    ) -> None:
        """Bind a producer session to a broker; use ``Broker.create_producer``."""
        self._broker = broker
        self.producer_id = producer_id
        self.epoch = epoch
        self.transactional = transactional
        self.idempotent = idempotent
        self._active_tx: Transaction | None = None
        self._sequences: dict[tuple[str, int], _SequenceState] = {}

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
        """Append one record on behalf of this producer session.

        A non-transactional producer appends an immediately committed record
        (applying the idempotence rules when ``idempotent`` is true).  A
        transactional producer appends inside its currently active transaction
        and raises ``InvalidTransactionStateError`` when no transaction is
        open.  A fenced session raises ``ProducerFencedError``.
        """
        self._ensure_current()
        if not self.transactional:
            return self._broker._produce_for_session(
                self,
                None,
                topic=topic,
                value=value,
                key=key,
                partition=partition,
                headers=headers,
                timestamp_ms=timestamp_ms,
                sequence=sequence,
            )
        transaction = self._active_tx
        if transaction is None:
            raise InvalidTransactionStateError(
                f"producer {self.producer_id} has no active transaction"
            )
        return transaction.produce(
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

        ``timeout_ms`` defaults to the broker's ``transaction_timeout_ms`` and
        must otherwise be a positive integer.  Only one transaction may be
        active per producer.  A fenced session raises ``ProducerFencedError``
        and a non-transactional producer raises ``TransactionError``.
        """
        self._ensure_current()
        if not self.transactional:
            raise TransactionError("producer is not transactional")
        if self._active_tx is not None:
            raise InvalidTransactionStateError(
                f"producer {self.producer_id} already has an active transaction"
            )
        timeout = self._broker._resolve_timeout(timeout_ms)
        return self._broker._begin_transaction(self, timeout)

    def next_sequence(self, topic: str, partition: int) -> int:
        """Return the next expected sequence for ``(topic, partition)``.

        Only idempotent producers track sequences.  The call never appends a
        record or consumes a sequence.  A non-idempotent producer raises
        ``ValueError`` and a fenced session raises ``ProducerFencedError``.
        """
        self._ensure_current()
        if not self.idempotent:
            raise ValueError("next_sequence requires an idempotent producer")
        self._broker._require_partition(topic, partition)
        state = self._sequences.get((topic, partition))
        return 0 if state is None else state.expected

    def _is_current(self) -> bool:
        """Return whether this session is still the current epoch of its producer."""
        return self._broker._current_producer(self.producer_id) is self

    def _ensure_current(self) -> None:
        """Raise ``ProducerFencedError`` when this session has been superseded."""
        if not self._is_current():
            raise ProducerFencedError(f"producer {self.producer_id} epoch {self.epoch} is fenced")

    def _fence(self) -> None:
        """Abort any transaction still owned by this session after a takeover."""
        transaction = self._active_tx
        if transaction is not None:
            transaction._abort("fenced")

    def _release_transaction(self, transaction: Transaction) -> None:
        """Forget ``transaction`` as this session's active transaction if it is."""
        if self._active_tx is transaction:
            self._active_tx = None

    def _state_for(self, topic: str, partition: int) -> _SequenceState:
        """Return the sequence state for a partition, creating it on first use."""
        key = (topic, partition)
        state = self._sequences.get(key)
        if state is None:
            state = _SequenceState()
            self._sequences[key] = state
        return state

    def _plan_sequence(
        self, topic: str, partition: int, sequence: int | None
    ) -> tuple[int, int | None]:
        """Resolve a sequence for a prospective append.

        Returns ``(sequence, duplicate_offset)``.  ``duplicate_offset`` is the
        original offset when the call is a replay and ``None`` when a new record
        must be appended.  Raises ``ValueError`` for an invalid sequence and
        ``OutOfOrderSequenceError`` for a gap or a stale sequence.
        """
        if sequence is not None and (
            not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 0
        ):
            raise ValueError("sequence must be a non-negative integer or None")
        state = self._sequences.get((topic, partition))
        expected = 0 if state is None else state.expected
        if sequence is None:
            return expected, None
        if sequence == expected:
            return sequence, None
        if sequence < expected and state is not None:
            original = state.recent.get(sequence)
            if original is not None:
                return sequence, original
        raise OutOfOrderSequenceError(
            f"sequence {sequence} for {topic}[{partition}] is not the next expected "
            f"sequence {expected} and is not a recent duplicate"
        )

    def _record_sequence(self, topic: str, partition: int, sequence: int, offset: int) -> None:
        """Advance the expected sequence and remember the accepted offset."""
        state = self._state_for(topic, partition)
        state.expected = sequence + 1
        state.recent[sequence] = offset
        cutoff = state.expected - DEDUP_WINDOW
        if cutoff > 0:
            state.recent = {
                accepted: position
                for accepted, position in state.recent.items()
                if accepted >= cutoff
            }
