"""Producer sessions and transactions for Sluice (feature skeleton).

The classes below define the public API that ``docs/SPEC.md`` requires.  Every
method raises ``NotImplementedError`` in the baseline; implementing them is the
task.  You may split the implementation across new modules under ``sluice/``
as long as the public names exported from ``sluice`` keep their signatures and
behaviour.
"""

from __future__ import annotations

from typing import Any

from .model import ProduceResult, TransactionState

#: Number of most recent accepted sequences that an idempotent producer may
#: replay as duplicates.  Fixed by the specification.
DEDUP_WINDOW = 5


class Transaction:
    """A single producer transaction.

    A transaction groups appends across topics/partitions together with staged
    consumer-group offset commits.  ``commit()`` makes all of them visible
    atomically; ``abort()`` (or a timeout, or producer fencing) makes none of
    them visible.
    """

    transaction_id: int
    state: TransactionState

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError("transactions are not implemented yet")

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
        """Append a pending record to this transaction."""
        raise NotImplementedError("transactions are not implemented yet")

    def send_offsets(self, group: str, topic: str, partition: int, offset: int) -> None:
        """Stage a consumer-group offset commit to be applied on ``commit()``."""
        raise NotImplementedError("transactions are not implemented yet")

    def commit(self) -> None:
        """Commit every pending record and staged offset of this transaction."""
        raise NotImplementedError("transactions are not implemented yet")

    def abort(self) -> None:
        """Abort this transaction; idempotent once the transaction is aborted."""
        raise NotImplementedError("transactions are not implemented yet")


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

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError("producer sessions are not implemented yet")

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
        """Append one committed record outside a transaction."""
        raise NotImplementedError("producer sessions are not implemented yet")

    def begin_transaction(self, *, timeout_ms: int | None = None) -> Transaction:
        """Open a transaction for this transactional producer."""
        raise NotImplementedError("transactions are not implemented yet")

    def next_sequence(self, topic: str, partition: int) -> int:
        """Return the next expected sequence for an idempotent producer."""
        raise NotImplementedError("producer sessions are not implemented yet")
