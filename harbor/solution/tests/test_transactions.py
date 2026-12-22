"""Reference regression suite for Sluice transactional messaging.

These tests use only the public API exported from ``sluice``.  They are the
reference solution's own tests; a submission is expected to ship a comparable
black-box suite in ``tests/test_transactions.py``.
"""

from __future__ import annotations

import pytest

from sluice import (
    Broker,
    InvalidTransactionStateError,
    OffsetOutOfRangeError,
    OutOfOrderSequenceError,
    ProducerFencedError,
    TransactionError,
    TransactionState,
    TransactionTimeoutError,
    UnknownPartitionError,
    UnknownProducerError,
)


@pytest.fixture()
def broker() -> Broker:
    """Return a broker with a two-partition topic ``t`` and a ``g`` group."""
    b = Broker()
    b.create_topic("t", partitions=2)
    return b


def _values(page) -> list[tuple[int, object]]:
    return [(record.offset, record.value) for record in page.records]


# ---------------------------------------------------------------------------
# producer sessions
# ---------------------------------------------------------------------------


def test_create_producer_defaults_and_validation(broker: Broker) -> None:
    plain = broker.create_producer()
    assert (plain.producer_id, plain.epoch) == (1, 0)
    assert (plain.transactional, plain.idempotent) == (False, False)

    idem = broker.create_producer(idempotent=True)
    assert (idem.producer_id, idem.epoch) == (2, 0)
    assert (idem.transactional, idem.idempotent) == (False, True)

    tx = broker.create_producer(transactional=True)
    assert (tx.producer_id, tx.epoch) == (3, 0)
    assert (tx.transactional, tx.idempotent) == (True, True)

    with pytest.raises(ValueError):
        broker.create_producer(transactional=True, idempotent=False)
    with pytest.raises(ValueError):
        broker.create_producer(transactional="yes")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        broker.create_producer(idempotent=1)  # type: ignore[arg-type]
    with pytest.raises(UnknownProducerError):
        broker.create_producer(producer_id=999)
    with pytest.raises(ValueError):
        broker.create_producer(producer_id=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        broker.create_producer(producer_id=plain.producer_id, transactional=True)


def test_epoch_takeover_increments_epoch_and_inherits_flags(broker: Broker) -> None:
    first = broker.create_producer(transactional=True)
    second = broker.create_producer(producer_id=first.producer_id)
    assert first.epoch == 0 and second.epoch == 1
    assert second.producer_id == first.producer_id
    assert second.transactional is True and second.idempotent is True
    third = broker.create_producer(producer_id=first.producer_id, transactional=True)
    assert third.epoch == 2
    with pytest.raises(ValueError):
        broker.create_producer(producer_id=first.producer_id, idempotent=False)


# ---------------------------------------------------------------------------
# idempotent produce
# ---------------------------------------------------------------------------


def test_auto_sequences_are_per_partition_and_exposed(broker: Broker) -> None:
    producer = broker.create_producer(idempotent=True)
    assert producer.next_sequence("t", 0) == 0
    first = producer.produce("t", "a", partition=0)
    second = producer.produce("t", "b", partition=0)
    other = producer.produce("t", "c", partition=1)
    assert (first.sequence, first.duplicate, first.offset) == (0, False, 0)
    assert (second.sequence, second.duplicate, second.offset) == (1, False, 1)
    assert (other.sequence, other.duplicate, other.offset) == (0, False, 0)
    assert producer.next_sequence("t", 0) == 2
    assert producer.next_sequence("t", 1) == 1
    assert first.producer_id == producer.producer_id and first.epoch == 0
    with pytest.raises(UnknownPartitionError):
        producer.next_sequence("t", 5)


def test_duplicate_replay_returns_original_offset_without_appending(broker: Broker) -> None:
    producer = broker.create_producer(idempotent=True)
    original = producer.produce("t", "payload-1", partition=0)
    replay = producer.produce("t", "payload-1", partition=0, sequence=0)
    assert replay.duplicate is True
    assert replay.sequence == 0
    assert replay.offset == original.offset
    assert replay.producer_id == producer.producer_id
    assert broker.high_watermark("t", 0) == 1
    assert [r.value for r in broker.fetch("t", 0, 0).records] == ["payload-1"]
    # a replay with different payload still maps to the original offset
    weird = producer.produce("t", "different", partition=0, sequence=0)
    assert weird.duplicate is True and weird.offset == original.offset
    assert broker.high_watermark("t", 0) == 1


def test_dedupe_window_and_out_of_order_sequences(broker: Broker) -> None:
    producer = broker.create_producer(idempotent=True)
    for index in range(6):
        result = producer.produce("t", index, partition=0, sequence=index)
        assert result.sequence == index and result.duplicate is False
    assert producer.next_sequence("t", 0) == 6
    # expected - 5 .. expected - 1 are replayable
    for sequence in range(1, 6):
        replay = producer.produce("t", "dup", partition=0, sequence=sequence)
        assert replay.duplicate is True and replay.offset == sequence
    # sequence 0 fell out of the window; 7 skips a value
    with pytest.raises(OutOfOrderSequenceError):
        producer.produce("t", "stale", partition=0, sequence=0)
    with pytest.raises(OutOfOrderSequenceError):
        producer.produce("t", "gap", partition=0, sequence=8)
    assert broker.high_watermark("t", 0) == 6
    assert producer.next_sequence("t", 0) == 6
    accepted = producer.produce("t", "next", partition=0, sequence=6)
    assert accepted.offset == 6 and accepted.duplicate is False


def test_sequence_validation_and_non_idempotent_producer(broker: Broker) -> None:
    plain = broker.create_producer()
    with pytest.raises(ValueError):
        plain.produce("t", "x", partition=0, sequence=0)
    result = plain.produce("t", "x", partition=0)
    assert result.sequence is None and result.duplicate is False
    assert result.producer_id == plain.producer_id and result.epoch == 0
    with pytest.raises(ValueError):
        plain.next_sequence("t", 0)
    idem = broker.create_producer(idempotent=True)
    for bad in (-1, "0", 1.5, True):
        with pytest.raises(ValueError):
            idem.produce("t", "x", partition=0, sequence=bad)  # type: ignore[arg-type]
    accepted = idem.produce("t", "x", partition=0, sequence=0)
    assert accepted.sequence == 0 and accepted.offset == 1


def test_round_robin_advances_only_for_real_appends(broker: Broker) -> None:
    broker.create_topic("rr", partitions=3)
    producer = broker.create_producer(idempotent=True)
    first = producer.produce("rr", "v0")
    assert first.partition == 0 and first.sequence == 0
    assert broker.produce("rr", "r1").partition == 1
    assert broker.produce("rr", "r2").partition == 2
    # a rejected no-key append must not consume the next round-robin slot
    with pytest.raises(ValueError):
        broker.produce("rr", "bad", headers={"a": 1})
    # a no-key duplicate replay resolves to partition 0 again and appends nothing
    replay = producer.produce("rr", "v0", sequence=0)
    assert replay.duplicate is True and replay.partition == 0 and replay.offset == 0
    nxt = producer.produce("rr", "v1")
    assert (nxt.partition, nxt.sequence, nxt.duplicate) == (0, 1, False)
    assert broker.produce("rr", "r3").partition == 1


def test_idempotent_producers_have_independent_sequences(broker: Broker) -> None:
    first = broker.create_producer(idempotent=True)
    second = broker.create_producer(idempotent=True)
    assert first.produce("t", "a", partition=0).sequence == 0
    assert second.produce("t", "b", partition=0).sequence == 0
    assert first.produce("t", "c", partition=0).sequence == 1
    assert broker.high_watermark("t", 0) == 3


# ---------------------------------------------------------------------------
# transactions: visibility, LSO and fetch
# ---------------------------------------------------------------------------


def test_commit_makes_all_partitions_visible_atomically(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    first = tx.produce("t", "a", partition=0)
    second = tx.produce("t", "b", partition=1)
    assert (first.offset, second.offset) == (0, 0)
    assert tx.state == TransactionState.ACTIVE

    # pending records are in the log but blocked by the LSO for read_committed
    assert broker.high_watermark("t", 0) == 1 and broker.high_watermark("t", 1) == 1
    assert broker.last_stable_offset("t", 0) == 0
    assert broker.last_stable_offset("t", 1) == 0
    assert [r.value for r in broker.fetch("t", 0, 0).records] == ["a"]
    assert broker.fetch("t", 0, 0, isolation_level="read_committed").records == []
    assert broker.fetch("t", 1, 0, isolation_level="read_committed").records == []

    tx.commit()
    assert tx.state == TransactionState.COMMITTED
    assert broker.last_stable_offset("t", 0) == 1
    assert broker.last_stable_offset("t", 1) == 1
    page0 = broker.fetch("t", 0, 0, isolation_level="read_committed")
    page1 = broker.fetch("t", 1, 0, isolation_level="read_committed")
    assert _values(page0) == [(0, "a")] and page0.next_offset == 1
    assert _values(page1) == [(0, "b")] and page1.next_offset == 1
    assert page0.last_stable_offset == 1


def test_abort_hides_records_from_read_committed_only(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    tx.produce("t", "gone", partition=0)
    tx.abort()
    assert tx.state == TransactionState.ABORTED
    tx.abort()  # idempotent
    assert broker.high_watermark("t", 0) == 1
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert page.records == [] and page.next_offset == 1
    assert page.last_stable_offset == 1
    assert [r.value for r in broker.fetch("t", 0, 0).records] == ["gone"]
    broker.produce("t", "kept", partition=0)
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _values(page) == [(1, "kept")] and page.next_offset == 2


def test_lso_blocks_later_committed_records_until_open_transaction_resolves(
    broker: Broker,
) -> None:
    broker.produce("t", "r0", partition=0)
    slow = broker.create_producer(transactional=True)
    slow_tx = slow.begin_transaction()
    slow_tx.produce("t", "t1", partition=0)
    broker.produce("t", "r2", partition=0)
    fast = broker.create_producer(transactional=True)
    fast_tx = fast.begin_transaction()
    fast_tx.produce("t", "t2", partition=0)
    fast_tx.commit()
    assert broker.high_watermark("t", 0) == 4
    assert broker.last_stable_offset("t", 0) == 1

    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _values(page) == [(0, "r0")]
    assert page.next_offset == 1 and page.last_stable_offset == 1
    blocked = broker.fetch("t", 0, 1, isolation_level="read_committed")
    assert blocked.records == [] and blocked.next_offset == 1
    beyond = broker.fetch("t", 0, 2, isolation_level="read_committed")
    assert beyond.records == [] and beyond.next_offset == 2
    # read_uncommitted is unaffected and reports the current LSO
    assert _values(broker.fetch("t", 0, 0)) == [(0, "r0"), (1, "t1"), (2, "r2"), (3, "t2")]
    assert broker.fetch("t", 0, 0).last_stable_offset == 1

    slow_tx.commit()
    assert broker.last_stable_offset("t", 0) == 4
    page = broker.fetch("t", 0, 1, isolation_level="read_committed")
    assert _values(page) == [(1, "t1"), (2, "r2"), (3, "t2")]
    assert page.next_offset == 4


def test_interleaved_transactions_commit_then_abort_advance_lso(broker: Broker) -> None:
    broker.produce("t", "base", partition=0)
    first = broker.create_producer(transactional=True).begin_transaction()
    first.produce("t", "first", partition=0)
    second = broker.create_producer(transactional=True).begin_transaction()
    second.produce("t", "second", partition=0)
    assert broker.last_stable_offset("t", 0) == 1
    second.commit()
    assert broker.last_stable_offset("t", 0) == 1  # the earlier transaction still blocks
    first.abort()
    assert broker.last_stable_offset("t", 0) == 3
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _values(page) == [(0, "base"), (2, "second")]
    assert page.next_offset == 3


def test_aborted_prefix_is_skipped_and_next_offset_advances(broker: Broker) -> None:
    broker.produce("t", "r0", partition=0)
    tx = broker.create_producer(transactional=True).begin_transaction()
    tx.produce("t", "a1", partition=0)
    tx.produce("t", "a2", partition=0)
    tx.abort()
    broker.produce("t", "r3", partition=0)
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _values(page) == [(0, "r0"), (3, "r3")] and page.next_offset == 4
    page = broker.fetch("t", 0, 1, isolation_level="read_committed")
    assert _values(page) == [(3, "r3")] and page.next_offset == 4
    page = broker.fetch("t", 0, 1, max_records=1, isolation_level="read_committed")
    assert _values(page) == [(3, "r3")] and page.next_offset == 4
    zero = broker.fetch("t", 0, 1, max_records=0, isolation_level="read_committed")
    assert zero.records == [] and zero.next_offset == 1


def test_read_committed_byte_budget_ignores_aborted_records(broker: Broker) -> None:
    broker.produce("t", "aaaa", partition=0)
    tx = broker.create_producer(transactional=True).begin_transaction()
    tx.produce("t", "bbbbbb", partition=0)
    tx.abort()
    broker.produce("t", "cccc", partition=0)
    broker.produce("t", "dddd", partition=0)
    page = broker.fetch("t", 0, 1, max_bytes=4, isolation_level="read_committed")
    assert _values(page) == [(2, "cccc")]
    assert page.next_offset == 3
    page = broker.fetch("t", 0, 0, max_bytes=4, isolation_level="read_committed")
    assert _values(page) == [(0, "aaaa")]
    # the aborted record at 1 is skipped before the budget stops at record 2
    assert page.next_offset == 2


def test_lso_is_tracked_per_partition(broker: Broker) -> None:
    broker.produce("t", "p0", partition=0)
    tx = broker.create_producer(transactional=True).begin_transaction()
    tx.produce("t", "only-p1", partition=1)
    assert broker.last_stable_offset("t", 0) == 1
    assert broker.last_stable_offset("t", 1) == 0
    assert _values(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(0, "p0")]
    tx.commit()
    assert broker.last_stable_offset("t", 1) == 1


# ---------------------------------------------------------------------------
# offset commits
# ---------------------------------------------------------------------------


def test_staged_offsets_are_invisible_until_commit(broker: Broker) -> None:
    for index in range(2):
        broker.produce("t", index, partition=0)
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    tx.send_offsets("g", "t", 0, 2)
    assert broker.fetch_committed("g", "t", 0) is None
    broker.commit_offset("g", "t", 0, 1)
    assert broker.fetch_committed("g", "t", 0) == 1
    tx.send_offsets("g", "t", 0, 2)  # replaces the staged 2 with the same value
    tx.commit()
    assert broker.fetch_committed("g", "t", 0) == 2


def test_staged_offsets_are_atomic_and_discarded_on_abort(broker: Broker) -> None:
    for index in range(2):
        broker.produce("t", index, partition=0)
    broker.produce("t", "p1", partition=1)
    producer = broker.create_producer(transactional=True)
    bad = producer.begin_transaction()
    bad.send_offsets("g1", "t", 0, 2)
    bad.send_offsets("g2", "t", 1, 1)
    bad.send_offsets("g1", "t", 0, 1)  # last write wins
    bad.abort()
    assert broker.fetch_committed("g1", "t", 0) is None
    assert broker.fetch_committed("g2", "t", 1) is None

    good = producer.begin_transaction()
    good.send_offsets("g1", "t", 0, 1)
    good.send_offsets("g2", "t", 1, 1)
    good.send_offsets("g1", "t", 0, 2)
    good.commit()
    assert broker.fetch_committed("g1", "t", 0) == 2
    assert broker.fetch_committed("g2", "t", 1) == 1


def test_send_offsets_validates_before_staging(broker: Broker) -> None:
    broker.produce("t", "only", partition=0)
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    with pytest.raises(OffsetOutOfRangeError):
        tx.send_offsets("g", "t", 0, 2)
    with pytest.raises(ValueError):
        tx.send_offsets("", "t", 0, 1)
    with pytest.raises(UnknownPartitionError):
        tx.send_offsets("g", "t", 7, 1)
    assert tx.state == TransactionState.ACTIVE
    assert broker.fetch_committed("g", "t", 0) is None
    tx.send_offsets("g", "t", 0, 1)
    tx.commit()
    assert broker.fetch_committed("g", "t", 0) == 1


def test_consume_transform_produce_loop_is_atomic(broker: Broker) -> None:
    broker.create_topic("out", partitions=1)
    broker.produce("t", "m0", partition=0)
    broker.produce("t", "m1", partition=0)
    consumer = broker.create_producer(transactional=True)
    tx = consumer.begin_transaction()
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    for record in page.records:
        tx.produce("out", record.value.upper(), partition=0)
    tx.send_offsets("g", "t", 0, page.next_offset)
    assert broker.fetch_committed("g", "t", 0) is None
    assert broker.fetch("out", 0, 0, isolation_level="read_committed").records == []
    tx.commit()
    assert broker.fetch_committed("g", "t", 0) == 2
    output = broker.fetch("out", 0, 0, isolation_level="read_committed").records
    assert [r.value for r in output] == ["M0", "M1"]


# ---------------------------------------------------------------------------
# state machine, timeouts and fencing
# ---------------------------------------------------------------------------


def test_transaction_state_errors(broker: Broker) -> None:
    plain = broker.create_producer()
    with pytest.raises(TransactionError):
        plain.begin_transaction()
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction()
    with pytest.raises(InvalidTransactionStateError):
        producer.begin_transaction()
    tx.produce("t", "x", partition=0)
    tx.commit()
    with pytest.raises(InvalidTransactionStateError):
        tx.produce("t", "y", partition=0)
    with pytest.raises(InvalidTransactionStateError):
        tx.send_offsets("g", "t", 0, 1)
    with pytest.raises(InvalidTransactionStateError):
        tx.commit()
    with pytest.raises(InvalidTransactionStateError):
        tx.abort()
    aborted = producer.begin_transaction()
    aborted.abort()
    with pytest.raises(InvalidTransactionStateError):
        aborted.commit()
    with pytest.raises(InvalidTransactionStateError):
        aborted.produce("t", "y", partition=0)
    with pytest.raises(InvalidTransactionStateError):
        aborted.send_offsets("g", "t", 0, 1)
    aborted.abort()
    assert aborted.state == TransactionState.ABORTED


def test_producer_produce_inside_and_outside_transaction(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    with pytest.raises(InvalidTransactionStateError):
        producer.produce("t", "outside", partition=0)
    tx = producer.begin_transaction()
    result = producer.produce("t", "inside", partition=0)
    assert result.producer_id == producer.producer_id and result.sequence == 0
    assert broker.fetch("t", 0, 0, isolation_level="read_committed").records == []
    tx.commit()
    assert _values(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(0, "inside")]
    with pytest.raises(InvalidTransactionStateError):
        producer.produce("t", "again", partition=0)


def test_aborted_transaction_still_consumes_sequence_numbers(broker: Broker) -> None:
    producer = broker.create_producer(transactional=True)
    first = producer.begin_transaction()
    first.produce("t", "aborted", partition=0)
    first.abort()
    assert producer.next_sequence("t", 0) == 1
    second = producer.begin_transaction()
    live = second.produce("t", "live", partition=0)
    assert live.offset == 1 and live.sequence == 1
    replay = second.produce("t", "replay", partition=0, sequence=0)
    assert replay.duplicate is True and replay.offset == 0
    second.commit()
    assert broker.high_watermark("t", 0) == 2
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _values(page) == [(1, "live")] and page.next_offset == 2


def test_timeout_aborts_and_discards_offsets(broker: Broker) -> None:
    broker.produce("t", "pre", partition=0)
    producer = broker.create_producer(transactional=True)
    tx = producer.begin_transaction(timeout_ms=1000)
    tx.produce("t", "pending", partition=0)
    tx.send_offsets("g", "t", 0, 2)
    broker.advance_time(999)
    assert tx.state == TransactionState.ACTIVE
    broker.advance_time(1)
    assert tx.state == TransactionState.ABORTED
    assert broker.fetch_committed("g", "t", 0) is None
    assert broker.last_stable_offset("t", 0) == 2
    assert _values(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(0, "pre")]
    with pytest.raises(TransactionTimeoutError):
        tx.commit()
    with pytest.raises(TransactionTimeoutError):
        tx.produce("t", "late", partition=0)
    with pytest.raises(TransactionTimeoutError):
        tx.send_offsets("g", "t", 0, 1)
    tx.abort()  # no-op
    fresh = producer.begin_transaction()
    fresh.produce("t", "after", partition=0)
    fresh.commit()
    assert _values(broker.fetch("t", 0, 2, isolation_level="read_committed")) == [(2, "after")]


def test_timeout_only_expires_transactions_past_their_deadline(broker: Broker) -> None:
    broker.produce("t", "base", partition=0)
    producer = broker.create_producer(transactional=True)
    short = producer.begin_transaction(timeout_ms=500)
    short.produce("t", "short", partition=0)
    other = broker.create_producer(transactional=True)
    long_tx = other.begin_transaction(timeout_ms=900)
    long_tx.produce("t", "long", partition=0)
    broker.advance_time(500)
    assert short.state == TransactionState.ABORTED
    assert long_tx.state == TransactionState.ACTIVE
    assert broker.last_stable_offset("t", 0) == 2  # short (offset 1) aborted, long at 2
    long_tx.commit()
    assert broker.last_stable_offset("t", 0) == 3
    assert _values(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [
        (0, "base"),
        (2, "long"),
    ]
    with pytest.raises(TransactionTimeoutError):
        short.commit()
    # the same producer may open a new transaction after an expiry
    again = producer.begin_transaction()
    again.produce("t", "again", partition=0)
    again.commit()


def test_fencing_aborts_the_old_session_and_rejects_its_calls(broker: Broker) -> None:
    old = broker.create_producer(transactional=True)
    zombie = old.begin_transaction()
    zombie.produce("t", "zombie", partition=0)
    zombie.send_offsets("g", "t", 0, 1)
    assert broker.last_stable_offset("t", 0) == 0
    new = broker.create_producer(producer_id=old.producer_id)
    assert new.epoch == 1 and old.epoch == 0
    assert zombie.state == TransactionState.ABORTED
    assert broker.last_stable_offset("t", 0) == 1
    assert broker.fetch_committed("g", "t", 0) is None
    assert broker.fetch("t", 0, 0, isolation_level="read_committed").records == []
    assert [r.value for r in broker.fetch("t", 0, 0).records] == ["zombie"]

    with pytest.raises(ProducerFencedError):
        old.produce("t", "old-write", partition=0)
    with pytest.raises(ProducerFencedError):
        old.begin_transaction()
    with pytest.raises(ProducerFencedError):
        old.next_sequence("t", 0)
    with pytest.raises(ProducerFencedError):
        zombie.produce("t", "old-tx-write", partition=0)
    with pytest.raises(ProducerFencedError):
        zombie.send_offsets("g", "t", 0, 1)
    with pytest.raises(ProducerFencedError):
        zombie.commit()
    zombie.abort()  # no-op on an already-aborted transaction

    assert new.next_sequence("t", 0) == 0  # sequence state is fresh per epoch
    fresh = new.begin_transaction()
    fresh.produce("t", "new", partition=0)
    fresh.commit()
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _values(page) == [(1, "new")] and page.next_offset == 2
    assert broker.high_watermark("t", 0) == 2


def test_committed_transaction_is_not_affected_by_later_fencing(broker: Broker) -> None:
    old = broker.create_producer(transactional=True)
    tx = old.begin_transaction()
    tx.produce("t", "kept", partition=0)
    tx.commit()
    new = broker.create_producer(producer_id=old.producer_id)
    assert new.epoch == 1
    assert _values(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(0, "kept")]
    with pytest.raises(ProducerFencedError):
        old.produce("t", "late", partition=0)
