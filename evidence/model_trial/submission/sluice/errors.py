"""Exception hierarchy for the Sluice in-process message broker."""

from __future__ import annotations


class SluiceError(Exception):
    """Base class for every error raised by Sluice."""


class TopicExistsError(SluiceError):
    """Raised when creating a topic whose name is already registered."""


class UnknownTopicError(SluiceError):
    """Raised when an operation refers to a topic that has not been created."""


class UnknownPartitionError(SluiceError):
    """Raised when a partition index is outside ``[0, partition_count)``."""


class OffsetOutOfRangeError(SluiceError):
    """Raised when an offset is negative or beyond the partition high watermark."""


class UnknownProducerError(SluiceError):
    """Raised when resuming a producer id that was never created."""


class ProducerFencedError(SluiceError):
    """Raised when a producer instance has been superseded by a newer epoch."""


class OutOfOrderSequenceError(SluiceError):
    """Raised when a non-duplicate explicit sequence is not the next expected value."""


class TransactionError(SluiceError):
    """Base class for transaction lifecycle errors."""


class InvalidTransactionStateError(TransactionError):
    """Raised when an operation is not legal in the transaction's current state."""


class TransactionTimeoutError(TransactionError):
    """Raised when an operation touches a transaction that has already timed out."""
