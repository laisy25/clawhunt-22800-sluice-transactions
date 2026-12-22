"""Sluice: a small in-process partitioned message broker.

Public exports
--------------
``Broker``
    Partitioned log, consumer-group offsets, deterministic clock.
``Producer`` / ``Transaction``
    Producer sessions (idempotent and transactional) -- feature to implement.
``DEDUP_WINDOW``
    Number of replayable sequences for an idempotent producer (5).
"""

from .broker import DEFAULT_TRANSACTION_TIMEOUT_MS, Broker, payload_size
from .errors import (
    InvalidTransactionStateError,
    OffsetOutOfRangeError,
    OutOfOrderSequenceError,
    ProducerFencedError,
    SluiceError,
    TopicExistsError,
    TransactionError,
    TransactionTimeoutError,
    UnknownPartitionError,
    UnknownProducerError,
    UnknownTopicError,
)
from .model import FetchResult, ProduceResult, Record, TransactionState
from .transaction import DEDUP_WINDOW, Producer, Transaction

__all__ = [
    "Broker",
    "DEDUP_WINDOW",
    "DEFAULT_TRANSACTION_TIMEOUT_MS",
    "FetchResult",
    "InvalidTransactionStateError",
    "OffsetOutOfRangeError",
    "OutOfOrderSequenceError",
    "Producer",
    "ProducerFencedError",
    "ProduceResult",
    "Record",
    "SluiceError",
    "TopicExistsError",
    "Transaction",
    "TransactionError",
    "TransactionState",
    "TransactionTimeoutError",
    "UnknownPartitionError",
    "UnknownProducerError",
    "UnknownTopicError",
    "payload_size",
]
