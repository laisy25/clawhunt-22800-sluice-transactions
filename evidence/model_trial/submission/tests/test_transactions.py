"""Black-box tests for Sluice transactional messaging (docs/SPEC.md section 3).

The tests import only names exported from ``sluice`` so that they can be run
against any conforming implementation.  They cover producer sessions and
fencing, idempotent sequences and duplicate replay, transactions and staged
offsets, last-stable-offset visibility, timeouts and error precedence.
"""

from __future__ import annotations

import pytest

from sluice import (
    DEDUP_WINDOW,
    Broker,
    InvalidTransactionStateError,
    OffsetOutOfRangeError,
    OutOfOrderSequenceError,
    Producer,
    ProducerFencedError,
    SluiceError,
    Transaction,
    TransactionError,
    TransactionState,
    TransactionTimeoutError,
    UnknownPartitionError,
    UnknownProducerError,
    UnknownTopicError,
)


@pytest.fixture()
def broker() -> Broker:
    """Return a broker with a two-partition topic ``t`` and one-partition ``single``."""
    instance = Broker()
    instance.create_topic("t", partitions=2)
    instance.create_topic("single")
    return instance


# ---------------------------------------------------------------------------
# public API shape, producer sessions and flags
# ---------------------------------------------------------------------------


def test_public_api_shape_and_error_hierarchy(broker: Broker) -> None:
    assert DEDUP_WINDOW == 5
    assert issubclass(SluiceError, Exception)
    for error in (
        TransactionError,
        InvalidTransactionStateError,
        TransactionTimeoutError,
        ProducerFencedError,
        OutOfOrderSequenceError,
        UnknownProducerError,
        UnknownTopicError,
        UnknownPartitionError,
        OffsetOutOfRangeError,
    ):
        assert issubclass(error, SluiceError)
    assert issubclass(InvalidTransactionStateError, TransactionError)
    assert issubclass(TransactionTimeoutError, TransactionError)

    plain = broker.create_producer()
    assert isinstance(plain, Producer)
    assert (plain.producer_id, plain.epoch) == (1, 0)
    assert (plain.transactional, plain.idempotent) == (False, False)

    transactional = broker.create_producer(transactional=True)
    assert isinstance(transactional, Producer)
    assert (transactional.producer_id, transactional.epoch) == (2, 0)
    assert (transactional.transactional, transactional.idempotent) == (True, True)
    tx = transactional.begin_transaction()
    assert isinstance(tx, Transaction)
    assert tx.transaction_id == 1
    assert tx.state == "active"
    assert tx.state == TransactionState.ACTIVE


def test_producer_flag_defaults_and_validation(broker: Broker) -> None:
    idempotent = broker.create_producer(idempotent=True)
    assert (idempotent.transactional, idempotent.idempotent) == (False, True)

    explicit = broker.create_producer(transactional=False, idempotent=True)
    assert (explicit.transactional, explicit.idempotent) == (False, True)

    with pytest.raises(ValueError):
        broker.create_producer(transactional=True, idempotent=False)
    for bad in (1, 0, "yes", [], object()):
        with pytest.raises(ValueError):
            broker.create_producer(transactional=bad)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            broker.create_producer(idempotent=bad)  # type: ignore[arg-type]

    # A rejected creation must not consume the next producer id.
    fresh = broker.create_producer()
    assert fresh.producer_id == 3


def test_resume_inherits_flags_bumps_epoch_and_validates(broker: Broker) -> None:
    original = broker.create_producer(transactional=True)
    resumed = broker.create_producer(producer_id=original.producer_id)
    assert resumed.producer_id == original.producer_id
    assert resumed.epoch == 1
    assert (resumed.transactional, resumed.idempotent) == (True, True)

    again = broker.create_producer(
        producer_id=original.producer_id, transactional=True, idempotent=True
    )
    assert again.epoch == 2
    assert original.epoch == 0

    with pytest.raises(ValueError):
        broker.create_producer(producer_id=original.producer_id, transactional=False)
    with pytest.raises(ValueError):
        broker.create_producer(producer_id=original.producer_id, idempotent=False)
    with pytest.raises(ValueError):
        broker.create_producer(
            producer_id=original.producer_id,
            transactional=1,  # type: ignore[arg-type]
        )
    with pytest.raises(ValueError):
        broker.create_producer(producer_id=True)  # type: ignore[arg-type]
    with pytest.raises(UnknownProducerError):
        broker.create_producer(producer_id=99)
    with pytest.raises(UnknownProducerError):
        broker.create_producer(producer_id=0)

    # Mismatched or unknown resumes must not fence the current session.
    transaction = again.begin_transaction()
    transaction.produce("single", "still-current")
    transaction.commit()
    assert broker.fetch("single", 0, 0).records[0].value == "still-current"

    plain = broker.create_producer()
    with pytest.raises(ValueError):
        broker.create_producer(producer_id=plain.producer_id, transactional=True)
    with pytest.raises(ValueError):
        broker.create_producer(producer_id=plain.producer_id, idempotent=True)
    plain.produce("single", "still-plain")
    assert broker.fetch("single", 0, 1).records[0].value == "still-plain"


# ---------------------------------------------------------------------------
# idempotent sequences and duplicate replay
# ---------------------------------------------------------------------------


def test_idempotent_produce_and_duplicate_replay(broker: Broker) -> None:
    producer = broker.create_producer(idempotent=True)
    assert producer.next_sequence("single", 0) == 0

    first = producer.produce("single", "a")
    assert (first.topic, first.partition, first.offset) == ("single", 0, 0)
    assert (first.sequence, first.duplicate) == (0, False)
    assert (first.producer_id, first.epoch) == (producer.producer_id, 0)

    second = producer.produce("single", "b", sequence=1)
    assert (second.offset, second.sequence, second.duplicate) == (1, 1, False)
    assert producer.next_sequence("single", 0) == 2

    replay = producer.produce("single", "DIFFERENT-PAYLOAD", sequence=1)
    assert replay.duplicate is True
    assert (replay.topic, replay.partition, replay.offset) == ("single", 0, 1)
    assert replay.sequence == 1
    assert (replay.producer_id, replay.epoch) == (producer.producer_id, 0)
    assert producer.next_sequence("single", 0) == 2
    assert broker.high_watermark("single", 0) == 2

    replay_zero = producer.produce("single", "x", sequence=0)
    assert (replay_zero.offset, replay_zero.sequence, replay_zero.duplicate) == (0, 0, True)
    assert broker.high_watermark("single", 0) == 2

    third = producer.produce("single", "c")
    assert (third.offset, third.sequence, third.duplicate) == (2, 2, False)
    page = broker.fetch("single", 0, 0)
    assert [record.value for record in page.records] == ["a", "b", "c"]


def test_sequence_window_gaps_and_stale_sequences(broker: Broker) -> None:
    producer = broker.create_producer(idempotent=True)
    for index in range(DEDUP_WINDOW + 1):
        result = producer.produce("single", f"m{index}", sequence=index)
        assert (result.offset, result.sequence, result.duplicate) == (index, index, False)
    expected = DEDUP_WINDOW + 1
    assert producer.next_sequence("single", 0) == expected
    assert broker.high_watermark("single", 0) == expected

    boundary = producer.produce("single", "dup", sequence=expected - DEDUP_WINDOW)
    assert (boundary.duplicate, boundary.offset) == (True, expected - DEDUP_WINDOW)
    assert broker.high_watermark("single", 0) == expected

    with pytest.raises(OutOfOrderSequenceError):
        producer.produce("single", "stale", sequence=expected - DEDUP_WINDOW - 1)
    with pytest.raises(OutOfOrderSequenceError):
        producer.produce("single", "gap", sequence=expected + 2)
    assert broker.high_watermark("single", 0) == expected
    assert producer.next_sequence("single", 0) == expected

    # Out-of-order calls change no state: the next sequence still appends.
    result = producer.produce("single", "next")
    assert (result.offset, result.sequence, result.duplicate) == (expected, expected, False)

    # A fresh producer's first explicit sequence must be 0, not a gap.
    other = broker.create_producer(idempotent=True)
    with pytest.raises(OutOfOrderSequenceError):
        other.produce("single", "gap", sequence=1)
    assert other.produce("single", "zero").sequence == 0


def test_sequence_validation_and_non_idempotent_producers(broker: Broker) -> None:
    producer = broker.create_producer(idempotent=True)
    for bad in (-1, True, False, "0", 1.5):
        with pytest.raises(ValueError):
            producer.produce("single", "v", sequence=bad)  # type: ignore[arg-type]
    assert broker.high_watermark("single", 0) == 0
    assert producer.next_sequence("single", 0) == 0

    with pytest.raises(UnknownTopicError):
        producer.next_sequence("missing", 0)
    with pytest.raises(UnknownPartitionError):
        producer.next_sequence("single", 5)
    with pytest.raises(UnknownPartitionError):
        producer.next_sequence("single", True)  # type: ignore[arg-type]

    plain = broker.create_producer()
    with pytest.raises(ValueError):
        plain.produce("single", "v", sequence=0)
    assert broker.high_watermark("single", 0) == 0
    result = plain.produce("single", "hello")
    assert (result.offset, result.sequence, result.duplicate) == (0, None, False)
    assert (result.producer_id, result.epoch) == (plain.producer_id, 0)
    with pytest.raises(ValueError):
        plain.next_sequence("single", 0)
    with pytest.raises(TransactionError):
        plain.begin_transaction()


def test_sequence_state_is_scoped_per_partition_topic_and_producer(broker: Broker) -> None:
    producer = broker.create_producer(idempotent=True)
    p0 = producer.produce("t", "p0", partition=0)
    p1 = producer.produce("t", "p1", partition=1)
    assert (p0.offset, p0.sequence) == (0, 0)
    assert (p1.offset, p1.sequence) == (0, 0)
    assert producer.next_sequence("t", 0) == 1
    assert producer.next_sequence("t", 1) == 1

    other_topic = producer.produce("single", "s0")
    assert (other_topic.offset, other_topic.sequence) == (0, 0)

    duplicate = producer.produce("t", "again", partition=0, sequence=0)
    assert (duplicate.partition, duplicate.offset, duplicate.duplicate) == (0, 0, True)

    other_producer = broker.create_producer(idempotent=True)
    fresh = other_producer.produce("t", "other", partition=0)
    assert (fresh.offset, fresh.sequence, fresh.duplicate) == (1, 0, False)
    assert other_producer.next_sequence("t", 0) == 1
    assert producer.next_sequence("t", 0) == 1


# ---------------------------------------------------------------------------
# transactions: pending records, commit and abort
# ---------------------------------------------------------------------------


def test_transaction_pending_commit_and_visibility(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    assert (tx.transaction_id, tx.state) == (1, "active")

    pending = tx.produce("single", "p1")
    assert (pending.topic, pending.partition, pending.offset) == ("single", 0, 0)
    assert (pending.sequence, pending.duplicate) == (0, False)
    assert (pending.producer_id, pending.epoch) == (producer.producer_id, 0)

    assert broker.high_watermark("single", 0) == 1
    assert broker.last_stable_offset("single", 0) == 0

    uncommitted = broker.fetch("single", 0, 0, isolation_level="read_uncommitted")
    assert [record.value for record in uncommitted.records] == ["p1"]
    assert (uncommitted.next_offset, uncommitted.last_stable_offset) == (1, 0)
    committed = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert committed.records == []
    assert (committed.next_offset, committed.last_stable_offset) == (0, 0)

    with pytest.raises(InvalidTransactionStateError):
        producer.begin_transaction()

    tx.commit()
    assert tx.state == TransactionState.COMMITTED
    assert broker.last_stable_offset("single", 0) == 1
    page = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in page.records] == ["p1"]
    assert (page.next_offset, page.last_stable_offset) == (1, 1)

    with pytest.raises(InvalidTransactionStateError):
        tx.produce("single", "late")
    with pytest.raises(InvalidTransactionStateError):
        tx.send_offsets("group", "single", 0, 1)
    with pytest.raises(InvalidTransactionStateError):
        tx.commit()
    with pytest.raises(InvalidTransactionStateError):
        tx.abort()

    second = producer.begin_transaction()
    assert second.transaction_id == 2
    second.produce("single", "p2")
    second.abort()
    assert second.state == TransactionState.ABORTED


def test_transactional_producer_produce_requires_active_transaction(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    with pytest.raises(InvalidTransactionStateError):
        producer.produce("single", "outside")
    assert broker.high_watermark("single", 0) == 0

    tx = producer.begin_transaction()
    result = producer.produce("single", "inside")
    assert (result.offset, result.sequence) == (0, 0)
    assert broker.last_stable_offset("single", 0) == 0
    assert broker.fetch("single", 0, 0, isolation_level="read_committed").records == []
    tx.commit()
    assert [record.value for record in broker.fetch("single", 0, 0).records] == ["inside"]

    with pytest.raises(InvalidTransactionStateError):
        producer.produce("single", "again")
    other = producer.begin_transaction()
    other.abort()
    with pytest.raises(InvalidTransactionStateError):
        producer.produce("single", "after-abort")


def test_transaction_abort_hides_records_and_is_idempotent(broker: Broker) -> None:
    broker.produce("single", "base")
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    tx.produce("single", "a")
    tx.produce("single", "b")
    assert broker.high_watermark("single", 0) == 3
    assert broker.last_stable_offset("single", 0) == 1

    assert tx.abort() is None
    assert tx.state == TransactionState.ABORTED
    assert broker.high_watermark("single", 0) == 3
    assert broker.last_stable_offset("single", 0) == 3
    assert tx.abort() is None

    raw = broker.fetch("single", 0, 0, isolation_level="read_uncommitted")
    assert [record.value for record in raw.records] == ["base", "a", "b"]
    assert (raw.next_offset, raw.last_stable_offset) == (3, 3)
    committed = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in committed.records] == ["base"]
    assert (committed.next_offset, committed.last_stable_offset) == (3, 3)

    with pytest.raises(InvalidTransactionStateError):
        tx.produce("single", "late")
    with pytest.raises(InvalidTransactionStateError):
        tx.send_offsets("g", "single", 0, 3)
    with pytest.raises(InvalidTransactionStateError):
        tx.commit()

    replacement = producer.begin_transaction()
    replacement.produce("single", "c")
    replacement.commit()
    committed_after = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in committed_after.records] == ["base", "c"]
    assert committed_after.next_offset == 4


def test_transaction_sequences_duplicates_and_aborted_originals(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    first = tx.produce("single", "a")
    assert (first.offset, first.sequence) == (0, 0)

    with pytest.raises(OutOfOrderSequenceError):
        tx.produce("single", "gap", sequence=5)
    assert tx.state == TransactionState.ACTIVE
    assert producer.next_sequence("single", 0) == 1

    replay = tx.produce("single", "a-replay", sequence=0)
    assert (replay.offset, replay.sequence, replay.duplicate) == (0, 0, True)
    assert broker.high_watermark("single", 0) == 1

    second = tx.produce("single", "b")
    assert (second.offset, second.sequence) == (1, 1)
    tx.commit()
    assert [record.value for record in broker.fetch("single", 0, 0).records] == ["a", "b"]

    doomed = producer.begin_transaction()
    doomed_record = doomed.produce("single", "c")
    assert (doomed_record.offset, doomed_record.sequence) == (2, 2)
    doomed.abort()
    assert producer.next_sequence("single", 0) == 3

    third = producer.begin_transaction()
    replay_aborted = third.produce("single", "c-replay", sequence=2)
    assert (replay_aborted.offset, replay_aborted.sequence, replay_aborted.duplicate) == (
        2,
        2,
        True,
    )
    assert broker.high_watermark("single", 0) == 3

    final = third.produce("single", "d")
    assert (final.offset, final.sequence) == (3, 3)
    third.commit()

    raw = broker.fetch("single", 0, 0, isolation_level="read_uncommitted")
    assert [record.value for record in raw.records] == ["a", "b", "c", "d"]
    committed = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in committed.records] == ["a", "b", "d"]
    assert (committed.next_offset, committed.last_stable_offset) == (4, 4)


# ---------------------------------------------------------------------------
# staged consumer-group offsets
# ---------------------------------------------------------------------------


def test_send_offsets_staged_until_commit_and_last_call_wins(broker: Broker) -> None:
    for index in range(3):
        broker.produce("single", f"m{index}")
    producer = broker.create_producer(transactional=True)

    tx = producer.begin_transaction()
    tx.send_offsets("g", "single", 0, 2)
    assert broker.fetch_committed("g", "single", 0) is None
    tx.send_offsets("g", "single", 0, 1)
    tx.send_offsets("g2", "single", 0, 2)
    assert broker.fetch_committed("g", "single", 0) is None
    assert broker.fetch_committed("g2", "single", 0) is None
    tx.commit()
    assert broker.fetch_committed("g", "single", 0) == 1
    assert broker.fetch_committed("g2", "single", 0) == 2

    aborted = producer.begin_transaction()
    aborted.send_offsets("g", "single", 0, 0)
    aborted.abort()
    assert broker.fetch_committed("g", "single", 0) == 1

    # Staging with pending records sees the already-advanced high watermark.
    combined = producer.begin_transaction()
    combined.produce("single", "m3")
    combined.produce("single", "m4")
    combined.send_offsets("g", "single", 0, 5)
    combined.commit()
    assert broker.fetch_committed("g", "single", 0) == 5
    values = [record.value for record in broker.fetch("single", 0, 0).records]
    assert values == ["m0", "m1", "m2", "m3", "m4"]


def test_send_offsets_validation_and_failed_call_stages_nothing(broker: Broker) -> None:
    broker.produce("single", "m0")
    broker.produce("single", "m1")
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    tx.send_offsets("g", "single", 0, 1)

    with pytest.raises(ValueError):
        tx.send_offsets("", "single", 0, 0)
    with pytest.raises(ValueError):
        tx.send_offsets("   ", "single", 0, 0)
    with pytest.raises(UnknownTopicError):
        tx.send_offsets("g", "missing", 0, 0)
    with pytest.raises(UnknownPartitionError):
        tx.send_offsets("g", "single", 3, 0)
    with pytest.raises(OffsetOutOfRangeError):
        tx.send_offsets("g", "single", 0, 3)
    with pytest.raises(OffsetOutOfRangeError):
        tx.send_offsets("g", "single", 0, -1)
    with pytest.raises(OffsetOutOfRangeError):
        tx.send_offsets("g", "single", 0, True)  # type: ignore[arg-type]

    assert broker.fetch_committed("g", "single", 0) is None
    tx.commit()
    assert broker.fetch_committed("g", "single", 0) == 1

    next_tx = producer.begin_transaction()
    with pytest.raises(OffsetOutOfRangeError):
        next_tx.send_offsets("g", "single", 0, 3)
    next_tx.send_offsets("g", "single", 0, 2)
    next_tx.commit()
    assert broker.fetch_committed("g", "single", 0) == 2


# ---------------------------------------------------------------------------
# last stable offset and read_committed visibility
# ---------------------------------------------------------------------------


def test_lso_blocks_read_committed_until_commit(broker: Broker) -> None:
    for index in range(5):
        broker.produce("single", f"r{index}")
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    tx.produce("single", "t5")
    broker.produce("single", "raw6")
    tx.produce("single", "t7")
    assert broker.high_watermark("single", 0) == 8
    assert broker.last_stable_offset("single", 0) == 5

    page = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.offset for record in page.records] == [0, 1, 2, 3, 4]
    assert (page.next_offset, page.last_stable_offset, page.high_watermark) == (5, 5, 8)
    blocked = broker.fetch("single", 0, 5, isolation_level="read_committed")
    assert blocked.records == []
    assert (blocked.next_offset, blocked.last_stable_offset) == (5, 5)

    everything = broker.fetch("single", 0, 0, isolation_level="read_uncommitted")
    assert [record.offset for record in everything.records] == list(range(8))
    assert everything.last_stable_offset == 5

    tx.commit()
    assert broker.last_stable_offset("single", 0) == 8
    after = broker.fetch("single", 0, 5, isolation_level="read_committed")
    assert [record.value for record in after.records] == ["t5", "raw6", "t7"]
    assert (after.next_offset, after.last_stable_offset) == (8, 8)
    full = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.offset for record in full.records] == list(range(8))


def test_lso_two_open_transactions_and_late_commit(broker: Broker) -> None:
    for index in range(5):
        broker.produce("single", f"r{index}")
    first_producer = broker.create_producer(transactional=True)
    second_producer = broker.create_producer(transactional=True)
    first = first_producer.begin_transaction()
    second = second_producer.begin_transaction()
    first.produce("single", "first5")
    second.produce("single", "second6")
    assert broker.last_stable_offset("single", 0) == 5

    second.commit()
    assert broker.last_stable_offset("single", 0) == 5
    before = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.offset for record in before.records] == [0, 1, 2, 3, 4]
    assert (before.next_offset, before.last_stable_offset) == (5, 5)
    hidden = broker.fetch("single", 0, 6, isolation_level="read_committed")
    assert hidden.records == []
    assert (hidden.next_offset, hidden.last_stable_offset) == (6, 5)

    first.abort()
    assert broker.last_stable_offset("single", 0) == 7
    after = broker.fetch("single", 0, 5, isolation_level="read_committed")
    assert [record.offset for record in after.records] == [6]
    assert after.records[0].value == "second6"
    assert (after.next_offset, after.last_stable_offset) == (7, 7)
    raw = broker.fetch("single", 0, 5, isolation_level="read_uncommitted")
    assert [(record.offset, record.value) for record in raw.records] == [
        (5, "first5"),
        (6, "second6"),
    ]


def test_lso_advances_to_next_open_transaction(broker: Broker) -> None:
    for index in range(5):
        broker.produce("single", f"r{index}")
    first_producer = broker.create_producer(transactional=True)
    second_producer = broker.create_producer(transactional=True)
    first = first_producer.begin_transaction()
    second = second_producer.begin_transaction()
    first.produce("single", "t1-a")  # offset 5
    second.produce("single", "t2-a")  # offset 6
    first.produce("single", "t1-b")  # offset 7
    assert broker.last_stable_offset("single", 0) == 5

    first.commit()
    assert broker.last_stable_offset("single", 0) == 6
    page = broker.fetch("single", 0, 5, isolation_level="read_committed")
    assert [(record.offset, record.value) for record in page.records] == [(5, "t1-a")]
    assert (page.next_offset, page.last_stable_offset) == (6, 6)
    assert broker.fetch("single", 0, 7, isolation_level="read_committed").records == []

    second.commit()
    assert broker.last_stable_offset("single", 0) == 8
    after = broker.fetch("single", 0, 5, isolation_level="read_committed")
    assert [(record.offset, record.value) for record in after.records] == [
        (5, "t1-a"),
        (6, "t2-a"),
        (7, "t1-b"),
    ]
    assert after.next_offset == 8


def test_lso_and_commit_are_per_partition(broker: Broker) -> None:
    broker.produce("t", "a", partition=0)
    broker.produce("t", "b", partition=0)
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    first = tx.produce("t", "p0", partition=0)
    second = tx.produce("t", "p1", partition=1)
    assert (first.partition, first.offset) == (0, 2)
    assert (second.partition, second.offset) == (1, 0)
    assert broker.last_stable_offset("t", 0) == 2
    assert broker.last_stable_offset("t", 1) == 0

    page0 = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert [record.value for record in page0.records] == ["a", "b"]
    assert page0.next_offset == 2
    page1 = broker.fetch("t", 1, 0, isolation_level="read_committed")
    assert page1.records == []
    assert (page1.next_offset, page1.last_stable_offset) == (0, 0)

    tx.commit()
    assert broker.last_stable_offset("t", 0) == 3
    assert broker.last_stable_offset("t", 1) == 1
    committed0 = broker.fetch("t", 0, 2, isolation_level="read_committed")
    committed1 = broker.fetch("t", 1, 0, isolation_level="read_committed")
    assert [record.value for record in committed0.records] == ["p0"]
    assert [record.value for record in committed1.records] == ["p1"]


def test_read_committed_skips_aborted_and_applies_limits(broker: Broker) -> None:
    broker.produce("single", "aaaa")  # offset 0, committed
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    tx.produce("single", "bbbb")  # offset 1, aborted
    tx.abort()
    broker.produce("single", "cccc")  # offset 2, committed
    broker.produce("single", "dddd")  # offset 3, committed
    assert broker.high_watermark("single", 0) == 4
    assert broker.last_stable_offset("single", 0) == 4

    limited = broker.fetch("single", 0, 0, max_records=2, isolation_level="read_committed")
    assert [record.offset for record in limited.records] == [0, 2]
    assert limited.next_offset == 3

    budget = broker.fetch("single", 0, 0, max_bytes=8, isolation_level="read_committed")
    assert [record.offset for record in budget.records] == [0, 2]
    assert budget.next_offset == 3

    tiny = broker.fetch("single", 0, 0, max_bytes=1, isolation_level="read_committed")
    assert [record.offset for record in tiny.records] == [0]
    assert tiny.next_offset == 2

    none = broker.fetch("single", 0, 0, max_records=0, isolation_level="read_committed")
    assert none.records == []
    assert none.next_offset == 0


def test_read_committed_offsets_and_validation_with_open_transaction(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    doomed = producer.begin_transaction()
    doomed.produce("single", "aborted0")
    doomed.abort()
    broker.produce("single", "aaaa")  # offset 1
    broker.produce("single", "bbbb")  # offset 2
    open_tx = producer.begin_transaction()
    open_tx.produce("single", "pending3")
    broker.produce("single", "raw4")
    assert broker.high_watermark("single", 0) == 5
    assert broker.last_stable_offset("single", 0) == 3

    visible = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in visible.records] == ["aaaa", "bbbb"]
    assert (visible.next_offset, visible.last_stable_offset) == (3, 3)

    page = broker.fetch("single", 0, 0, max_bytes=0, isolation_level="read_committed")
    assert [record.offset for record in page.records] == [1]
    assert (page.next_offset, page.last_stable_offset) == (2, 3)

    at_lso = broker.fetch("single", 0, 3, isolation_level="read_committed")
    assert at_lso.records == []
    assert (at_lso.next_offset, at_lso.last_stable_offset, at_lso.high_watermark) == (3, 3, 5)
    beyond = broker.fetch("single", 0, 4, isolation_level="read_committed")
    assert beyond.records == []
    assert beyond.next_offset == 4
    at_high = broker.fetch("single", 0, 5, isolation_level="read_committed")
    assert at_high.records == []
    assert at_high.next_offset == 5

    with pytest.raises(OffsetOutOfRangeError):
        broker.fetch("single", 0, 6, isolation_level="read_committed")
    with pytest.raises(OffsetOutOfRangeError):
        broker.fetch("single", 0, -1, isolation_level="read_committed")
    with pytest.raises(ValueError):
        broker.fetch("single", 0, 0, isolation_level="bogus")
    with pytest.raises(ValueError):
        broker.fetch("single", 0, 0, max_records=-1, isolation_level="read_committed")
    with pytest.raises(ValueError):
        broker.fetch("single", 0, 0, max_bytes=-1, isolation_level="read_committed")

    raw = broker.fetch("single", 0, 0)
    assert [record.offset for record in raw.records] == [0, 1, 2, 3, 4]
    assert (raw.next_offset, raw.last_stable_offset) == (5, 3)


def test_read_uncommitted_returns_pending_aborted_and_committed(broker: Broker) -> None:
    broker.produce("single", "raw0")
    producer = broker.create_producer(transactional=True)
    active = producer.begin_transaction()
    active.produce("single", "pending1")
    other = broker.create_producer(transactional=True)
    doomed = other.begin_transaction()
    doomed.produce("single", "aborted2")
    doomed.abort()
    broker.produce("single", "raw3")
    assert broker.last_stable_offset("single", 0) == 1

    page = broker.fetch("single", 0, 0)
    assert [(record.offset, record.value) for record in page.records] == [
        (0, "raw0"),
        (1, "pending1"),
        (2, "aborted2"),
        (3, "raw3"),
    ]
    assert (page.next_offset, page.high_watermark, page.last_stable_offset) == (4, 4, 1)
    committed = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in committed.records] == ["raw0"]
    assert (committed.next_offset, committed.last_stable_offset) == (1, 1)

    active.commit()
    assert broker.last_stable_offset("single", 0) == 4
    after = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [(record.offset, record.value) for record in after.records] == [
        (0, "raw0"),
        (1, "pending1"),
        (3, "raw3"),
    ]
    assert after.next_offset == 4


def test_read_committed_without_open_transactions_matches_baseline(broker: Broker) -> None:
    for value in ("aaaa", "bbbb", "cccc"):
        broker.produce("single", value)
    page = broker.fetch("single", 0, 0, max_bytes=8, isolation_level="read_committed")
    assert [record.value for record in page.records] == ["aaaa", "bbbb"]
    assert (page.next_offset, page.last_stable_offset) == (2, 3)
    empty = broker.fetch("single", 0, 3, isolation_level="read_committed")
    assert empty.records == []
    assert empty.next_offset == 3


# ---------------------------------------------------------------------------
# timeouts
# ---------------------------------------------------------------------------


def test_timeout_expires_transaction_at_deadline(broker: Broker) -> None:
    broker = Broker(transaction_timeout_ms=1000)
    broker.create_topic("single")
    broker.produce("single", "raw0")
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    tx.produce("single", "pending1")
    tx.send_offsets("g", "single", 0, 2)
    assert broker.high_watermark("single", 0) == 2
    assert broker.last_stable_offset("single", 0) == 1

    assert broker.advance_time(999) == 999
    assert tx.state == TransactionState.ACTIVE
    assert broker.last_stable_offset("single", 0) == 1
    assert broker.fetch_committed("g", "single", 0) is None

    assert broker.advance_time(1) == 1000
    assert tx.state == TransactionState.ABORTED
    assert broker.last_stable_offset("single", 0) == 2
    assert broker.high_watermark("single", 0) == 2
    assert broker.fetch_committed("g", "single", 0) is None
    committed = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in committed.records] == ["raw0"]
    assert (committed.next_offset, committed.last_stable_offset) == (2, 2)
    raw = broker.fetch("single", 0, 0)
    assert [record.value for record in raw.records] == ["raw0", "pending1"]

    with pytest.raises(TransactionTimeoutError):
        tx.commit()
    with pytest.raises(TransactionTimeoutError):
        tx.produce("single", "late")
    with pytest.raises(TransactionTimeoutError):
        tx.send_offsets("g", "single", 0, 2)
    assert tx.abort() is None
    assert tx.state == TransactionState.ABORTED

    replacement = producer.begin_transaction()
    replacement.produce("single", "after-timeout")
    replacement.commit()
    assert broker.last_stable_offset("single", 0) == 3
    after = broker.fetch("single", 0, 2, isolation_level="read_committed")
    assert [record.value for record in after.records] == ["after-timeout"]


def test_timeout_uses_start_time_custom_value_and_skips_finished(broker: Broker) -> None:
    broker = Broker(transaction_timeout_ms=10_000)
    broker.create_topic("single")
    producer = broker.create_producer(transactional=True)

    assert broker.advance_time(500) == 500
    short = producer.begin_transaction(timeout_ms=50)
    short.produce("single", "short")
    assert broker.advance_time(49) == 549
    assert short.state == TransactionState.ACTIVE
    assert broker.advance_time(1) == 550
    assert short.state == TransactionState.ABORTED

    long_running = producer.begin_transaction()
    long_running.produce("single", "long", timestamp_ms=10**9)
    assert broker.advance_time(9_999) == 10_549
    assert long_running.state == TransactionState.ACTIVE
    assert broker.advance_time(1) == 10_550
    assert long_running.state == TransactionState.ABORTED

    committed = producer.begin_transaction(timeout_ms=10)
    committed.produce("single", "committed")
    committed.commit()
    aborted = producer.begin_transaction(timeout_ms=10)
    aborted.produce("single", "aborted")
    aborted.abort()
    broker.advance_time(1_000)
    assert committed.state == TransactionState.COMMITTED
    assert aborted.state == TransactionState.ABORTED
    with pytest.raises(InvalidTransactionStateError):
        aborted.produce("single", "late")

    for bad in (0, -1, True, "100", 1.5):
        with pytest.raises(ValueError):
            producer.begin_transaction(timeout_ms=bad)  # type: ignore[arg-type]
    usable = producer.begin_transaction()
    usable.produce("single", "usable")
    usable.commit()


def test_advance_time_expires_only_overdue_transactions(broker: Broker) -> None:
    broker = Broker(transaction_timeout_ms=500)
    broker.create_topic("single")
    first_producer = broker.create_producer(transactional=True)
    second_producer = broker.create_producer(transactional=True)
    first = first_producer.begin_transaction(timeout_ms=100)
    second = second_producer.begin_transaction(timeout_ms=500)
    first.produce("single", "first")
    second.produce("single", "second")
    assert broker.last_stable_offset("single", 0) == 0

    assert broker.advance_time(100) == 100
    assert first.state == TransactionState.ABORTED
    assert second.state == TransactionState.ACTIVE
    assert broker.last_stable_offset("single", 0) == 1
    page = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert page.records == []
    assert (page.next_offset, page.last_stable_offset) == (1, 1)

    assert broker.advance_time(400) == 500
    assert second.state == TransactionState.ABORTED
    assert broker.last_stable_offset("single", 0) == 2
    raw = broker.fetch("single", 0, 0)
    assert [record.value for record in raw.records] == ["first", "second"]
    committed = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert committed.records == []
    assert committed.next_offset == 2


# ---------------------------------------------------------------------------
# epoch takeover and fencing
# ---------------------------------------------------------------------------


def test_fencing_aborts_active_transaction_and_blocks_old_session(broker: Broker) -> None:
    broker.produce("single", "raw0")
    old = broker.create_producer(transactional=True)
    tx = old.begin_transaction()
    tx.produce("single", "pending1")
    tx.send_offsets("g", "single", 0, 2)
    assert broker.last_stable_offset("single", 0) == 1

    new = broker.create_producer(producer_id=old.producer_id)
    assert new.producer_id == old.producer_id
    assert new.epoch == old.epoch + 1 == 1
    assert (new.transactional, new.idempotent) == (True, True)

    assert tx.state == TransactionState.ABORTED
    assert broker.high_watermark("single", 0) == 2
    assert broker.last_stable_offset("single", 0) == 2
    assert broker.fetch_committed("g", "single", 0) is None
    committed = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in committed.records] == ["raw0"]
    assert (committed.next_offset, committed.last_stable_offset) == (2, 2)
    raw = broker.fetch("single", 0, 0)
    assert [record.value for record in raw.records] == ["raw0", "pending1"]

    with pytest.raises(ProducerFencedError):
        tx.commit()
    with pytest.raises(ProducerFencedError):
        tx.produce("single", "late")
    with pytest.raises(ProducerFencedError):
        tx.send_offsets("g", "single", 0, 2)
    assert tx.abort() is None

    with pytest.raises(ProducerFencedError):
        old.produce("single", "old")
    with pytest.raises(ProducerFencedError):
        old.begin_transaction()
    with pytest.raises(ProducerFencedError):
        old.next_sequence("single", 0)
    with pytest.raises(ProducerFencedError):
        old.produce("missing-topic", "fenced-before-validation")
    with pytest.raises(ProducerFencedError):
        old.begin_transaction(timeout_ms=-1)

    assert new.next_sequence("single", 0) == 0
    fresh = new.begin_transaction()
    record = fresh.produce("single", "new-epoch")
    assert (record.offset, record.sequence, record.duplicate) == (2, 0, False)
    fresh.commit()
    committed_after = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in committed_after.records] == ["raw0", "new-epoch"]
    all_values = [record.value for record in broker.fetch("single", 0, 0).records]
    assert all_values == ["raw0", "pending1", "new-epoch"]

    third = broker.create_producer(producer_id=old.producer_id)
    assert third.epoch == 2
    with pytest.raises(ProducerFencedError):
        new.produce("single", "stale")
    assert tx.state == TransactionState.ABORTED


def test_fencing_preserves_committed_records_and_other_producers(broker: Broker) -> None:
    first = broker.create_producer(transactional=True)
    commit_tx = first.begin_transaction()
    commit_tx.produce("single", "committed")
    commit_tx.commit()

    other = broker.create_producer(transactional=True)
    other_tx = other.begin_transaction()
    other_tx.produce("single", "pending-other")
    other_tx.send_offsets("g", "single", 0, 2)

    resumed = broker.create_producer(producer_id=first.producer_id)
    assert resumed.epoch == 1
    assert commit_tx.state == TransactionState.COMMITTED
    page = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in page.records] == ["committed"]
    assert page.next_offset == 1

    with pytest.raises(ProducerFencedError):
        first.produce("single", "old-producer")
    with pytest.raises(ProducerFencedError):
        commit_tx.produce("single", "old-tx")

    # Fencing one producer leaves the other producer's open transaction alone.
    assert other_tx.state == TransactionState.ACTIVE
    assert broker.last_stable_offset("single", 0) == 1
    other_tx.commit()
    committed = broker.fetch("single", 0, 0, isolation_level="read_committed")
    assert [record.value for record in committed.records] == ["committed", "pending-other"]
    assert broker.fetch_committed("g", "single", 0) == 2

    broker.produce("single", "raw")
    assert broker.last_stable_offset("single", 0) == 3


def test_fencing_resets_sequence_state_for_new_epoch(broker: Broker) -> None:
    old = broker.create_producer(idempotent=True)
    first = old.produce("single", "a")
    second = old.produce("single", "b")
    assert (first.offset, first.sequence) == (0, 0)
    assert (second.offset, second.sequence) == (1, 1)
    assert old.next_sequence("single", 0) == 2

    new = broker.create_producer(producer_id=old.producer_id)
    assert new.epoch == 1
    assert new.next_sequence("single", 0) == 0
    fresh = new.produce("single", "new-a")
    assert (fresh.offset, fresh.sequence, fresh.duplicate) == (2, 0, False)
    assert new.next_sequence("single", 0) == 1

    with pytest.raises(ProducerFencedError):
        old.produce("single", "old")
    with pytest.raises(ProducerFencedError):
        old.next_sequence("single", 0)
    with pytest.raises(ProducerFencedError):
        old.produce("single", "old", sequence=0)


# ---------------------------------------------------------------------------
# state rules and error precedence
# ---------------------------------------------------------------------------


def test_error_precedence_and_transaction_remains_usable_after_errors(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    tx.produce("single", "ok")
    tx.send_offsets("g", "single", 0, 1)

    with pytest.raises(UnknownTopicError):
        tx.produce("missing", "v")
    with pytest.raises(UnknownPartitionError):
        tx.produce("single", "v", partition=9)
    with pytest.raises(ValueError):
        tx.produce("single", "v", headers={"a": 1})  # type: ignore[dict-item]
    with pytest.raises(ValueError):
        tx.produce("single", "v", timestamp_ms=-5)
    with pytest.raises(OutOfOrderSequenceError):
        tx.produce("single", "v", sequence=7)
    assert tx.state == TransactionState.ACTIVE
    assert broker.high_watermark("single", 0) == 1
    assert broker.fetch_committed("g", "single", 0) is None

    tx.commit()
    assert broker.fetch_committed("g", "single", 0) == 1
    assert [record.value for record in broker.fetch("single", 0, 0).records] == ["ok"]

    # Transaction state is checked before argument validation.
    with pytest.raises(InvalidTransactionStateError):
        tx.produce("missing", "v")
    with pytest.raises(InvalidTransactionStateError):
        tx.send_offsets("g", "missing", 0, 0)
    with pytest.raises(InvalidTransactionStateError):
        tx.commit()

    aborted = producer.begin_transaction()
    aborted.abort()
    with pytest.raises(InvalidTransactionStateError):
        aborted.produce("missing", "v")
    with pytest.raises(InvalidTransactionStateError):
        aborted.send_offsets("g", "missing", 0, 0)
    with pytest.raises(InvalidTransactionStateError):
        aborted.commit()


def test_begin_transaction_rules_and_ids(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    first = producer.begin_transaction()
    assert first.transaction_id == 1
    first.abort()
    second = producer.begin_transaction()
    assert second.transaction_id == 2
    second.commit()
    third = producer.begin_transaction()
    assert third.transaction_id == 3
    with pytest.raises(InvalidTransactionStateError):
        producer.begin_transaction()
    third.abort()
    assert third.state == "aborted"

    plain = broker.create_producer()
    with pytest.raises(TransactionError):
        plain.begin_transaction()
