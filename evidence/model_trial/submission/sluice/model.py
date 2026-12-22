"""Public data types exchanged with the Sluice broker."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class TransactionState(str, Enum):
    """Lifecycle state of a transaction.

    ``TransactionState`` is a ``str`` enum, so ``tx.state == "aborted"`` and
    ``tx.state == TransactionState.ABORTED`` both hold.
    """

    ACTIVE = "active"
    COMMITTED = "committed"
    ABORTED = "aborted"


@dataclass(frozen=True)
class Record:
    """A single record stored in a partition log.

    ``value`` is an opaque payload owned by the caller; the broker never
    inspects, copies or serialises it.  ``headers`` maps string keys to string
    values.  ``timestamp_ms`` is the broker clock value at append time unless
    the caller supplied an explicit timestamp.
    """

    topic: str
    partition: int
    offset: int
    value: Any
    key: str | bytes | None = None
    headers: dict[str, str] = field(default_factory=dict)
    timestamp_ms: int = 0


@dataclass(frozen=True)
class ProduceResult:
    """Outcome of an append operation.

    ``duplicate`` is ``True`` only when an idempotent producer re-sent an
    already accepted sequence number; ``offset`` then points at the original
    record.  ``sequence`` is ``None`` for raw appends and non-idempotent
    producers.  ``producer_id`` / ``epoch`` identify the producer session that
    performed the append.
    """

    topic: str
    partition: int
    offset: int
    sequence: int | None = None
    duplicate: bool = False
    producer_id: int | None = None
    epoch: int | None = None


@dataclass(frozen=True)
class FetchResult:
    """Outcome of a fetch operation.

    ``next_offset`` is where the caller should resume; ``high_watermark`` is
    the next offset that will be assigned by an append; ``last_stable_offset``
    is the first offset that read-committed consumers are not yet allowed to
    observe (equal to the high watermark when no transaction is open on the
    partition).
    """

    records: list[Record]
    next_offset: int
    high_watermark: int
    last_stable_offset: int
