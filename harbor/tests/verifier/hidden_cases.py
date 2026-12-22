"""Hidden functional acceptance cases for the Sluice transactional broker.

Every case drives the submission through the public API exported from
``sluice`` and checks a rule from ``docs/SPEC.md`` section 3-4.  Cases are
grouped so the verifier report can show which area failed.
"""

from __future__ import annotations

from typing import Any, Callable

Case = Callable[[Any], None]


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _fresh(sluice: Any, partitions: int = 2, extra_topics: tuple[str, ...] = ()) -> Any:
    broker = sluice.Broker()
    broker.create_topic("t", partitions)
    for name in extra_topics:
        broker.create_topic(name, partitions)
    return broker


def _expect(sluice: Any, error: str, fn: Callable[[], Any]) -> None:
    cls = getattr(sluice, error, None)
    if cls is None:
        if error == "ValueError":
            cls = ValueError
        else:
            raise AssertionError(f"sluice does not export {error}")
    try:
        fn()
    except cls:
        return
    except Exception as exc:  # noqa: BLE001 - report the wrong class clearly
        raise AssertionError(
            f"expected {error}, got {type(exc).__name__}: {exc}"
        ) from exc
    raise AssertionError(f"expected {error}, but no exception was raised")


def _vals(page: Any) -> list[tuple[int, Any]]:
    return [(record.offset, record.value) for record in page.records]


def _producer(sluice: Any, broker: Any, **kwargs: Any) -> Any:
    return broker.create_producer(**kwargs)


# ---------------------------------------------------------------------------
# sessions (4)
# ---------------------------------------------------------------------------


def c_api_surface(sluice: Any) -> None:
    assert sluice.DEDUP_WINDOW == 5
    assert sluice.DEFAULT_TRANSACTION_TIMEOUT_MS == 60_000
    assert sluice.TransactionState.ACTIVE == "active"
    assert sluice.TransactionState.COMMITTED == "committed"
    assert sluice.TransactionState.ABORTED == "aborted"
    for name in ("Producer", "Transaction", "Broker", "Record", "ProduceResult", "FetchResult"):
        assert isinstance(getattr(sluice, name), type), name
    for child, parent in (
        ("TopicExistsError", "SluiceError"),
        ("UnknownTopicError", "SluiceError"),
        ("UnknownPartitionError", "SluiceError"),
        ("OffsetOutOfRangeError", "SluiceError"),
        ("UnknownProducerError", "SluiceError"),
        ("ProducerFencedError", "SluiceError"),
        ("OutOfOrderSequenceError", "SluiceError"),
        ("TransactionError", "SluiceError"),
        ("InvalidTransactionStateError", "TransactionError"),
        ("TransactionTimeoutError", "TransactionError"),
    ):
        assert issubclass(getattr(sluice, child), getattr(sluice, parent)), child
    broker = sluice.Broker()
    assert broker.transaction_timeout_ms == 60_000
    assert sluice.Broker(transaction_timeout_ms=1234).transaction_timeout_ms == 1234
    broker.create_topic("t", 1)
    producer = broker.create_producer()
    assert isinstance(producer, sluice.Producer)
    tx = broker.create_producer(transactional=True).begin_transaction()
    assert isinstance(tx, sluice.Transaction)
    assert tx.transaction_id == 1
    assert tx.state == sluice.TransactionState.ACTIVE


def c_new_session_flags_and_validation(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    for bad in (0, -1):
        _expect(sluice, "ValueError", lambda bad=bad: sluice.Broker(transaction_timeout_ms=bad))
    for bad in (True, 1.5, "100"):
        _expect(sluice, "ValueError", lambda bad=bad: sluice.Broker(transaction_timeout_ms=bad))
    plain = broker.create_producer()
    assert (plain.producer_id, plain.epoch) == (1, 0)
    assert (plain.transactional, plain.idempotent) == (False, False)
    idem = broker.create_producer(idempotent=True)
    assert (idem.producer_id, idem.epoch) == (2, 0)
    assert (idem.transactional, idem.idempotent) == (False, True)
    tx = broker.create_producer(transactional=True)
    assert (tx.producer_id, tx.epoch) == (3, 0)
    assert (tx.transactional, tx.idempotent) == (True, True)
    _expect(sluice, "ValueError", lambda: broker.create_producer(transactional=True, idempotent=False))
    _expect(sluice, "ValueError", lambda: broker.create_producer(transactional="yes"))
    _expect(sluice, "ValueError", lambda: broker.create_producer(idempotent=1))
    _expect(sluice, "UnknownProducerError", lambda: broker.create_producer(producer_id=999))
    _expect(sluice, "ValueError", lambda: broker.create_producer(producer_id=True))
    _expect(sluice, "ValueError", lambda: broker.create_producer(producer_id="1"))
    _expect(
        sluice,
        "ValueError",
        lambda: broker.create_producer(producer_id=tx.producer_id, transactional=False),
    )


def c_resume_inherits_flags_and_bumps_epoch(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    first = broker.create_producer(transactional=True)
    second = broker.create_producer(producer_id=first.producer_id)
    assert (first.epoch, second.epoch) == (0, 1)
    assert second.producer_id == first.producer_id
    assert (second.transactional, second.idempotent) == (True, True)
    third = broker.create_producer(
        producer_id=first.producer_id, transactional=True, idempotent=True
    )
    assert third.epoch == 2
    idem = broker.create_producer(idempotent=True)
    resumed = broker.create_producer(producer_id=idem.producer_id)
    assert (resumed.transactional, resumed.idempotent, resumed.epoch) == (False, True, 1)
    plain = broker.create_producer()
    resumed_plain = broker.create_producer(producer_id=plain.producer_id)
    assert (resumed_plain.transactional, resumed_plain.idempotent, resumed_plain.epoch) == (
        False,
        False,
        1,
    )
    _expect(
        sluice,
        "ValueError",
        lambda: broker.create_producer(producer_id=idem.producer_id, idempotent=False),
    )


def c_failed_resume_does_not_fence(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    plain = broker.create_producer()
    result = plain.produce("t", "alive", partition=0)
    assert result.offset == 0
    _expect(sluice, "ValueError", lambda: broker.create_producer(producer_id=plain.producer_id, transactional=True))
    _expect(sluice, "ValueError", lambda: broker.create_producer(producer_id=plain.producer_id, idempotent=True))
    assert plain.epoch == 0
    assert plain.produce("t", "still-alive", partition=0).offset == 1
    idem = broker.create_producer(idempotent=True)
    _expect(sluice, "ValueError", lambda: broker.create_producer(producer_id=idem.producer_id, idempotent=False))
    assert idem.produce("t", "idem-alive", partition=0).sequence == 0
    assert idem.epoch == 0


# ---------------------------------------------------------------------------
# idempotence (7)
# ---------------------------------------------------------------------------


def c_auto_sequence_per_partition(sluice: Any) -> None:
    broker = _fresh(sluice, 2, ("u",))
    producer = _producer(sluice, broker, idempotent=True)
    assert producer.next_sequence("t", 0) == 0
    assert producer.next_sequence("t", 1) == 0
    first = producer.produce("t", "a", partition=0)
    second = producer.produce("t", "b", partition=0)
    other = producer.produce("t", "c", partition=1)
    third = producer.produce("u", "d", partition=0)
    assert (first.sequence, first.offset, first.duplicate) == (0, 0, False)
    assert (second.sequence, second.offset, second.duplicate) == (1, 1, False)
    assert (other.sequence, other.offset) == (0, 0)
    assert (third.sequence, third.offset) == (0, 0)
    assert producer.next_sequence("t", 0) == 2
    assert producer.next_sequence("t", 1) == 1
    assert producer.next_sequence("u", 0) == 1
    assert (first.producer_id, first.epoch) == (producer.producer_id, 0)
    _expect(sluice, "UnknownPartitionError", lambda: producer.next_sequence("t", 9))
    _expect(sluice, "UnknownTopicError", lambda: producer.next_sequence("missing", 0))
    plain = _producer(sluice, broker)
    _expect(sluice, "ValueError", lambda: plain.next_sequence("t", 0))


def c_explicit_sequence_accepted(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    producer = _producer(sluice, broker, idempotent=True)
    results = [producer.produce("t", i, partition=0, sequence=i) for i in (0, 1, 2)]
    assert [(r.offset, r.sequence, r.duplicate) for r in results] == [
        (0, 0, False),
        (1, 1, False),
        (2, 2, False),
    ]
    assert broker.high_watermark("t", 0) == 3
    assert producer.next_sequence("t", 0) == 3


def c_duplicate_within_window_returns_original(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    producer = _producer(sluice, broker, idempotent=True)
    for index in range(6):
        producer.produce("t", f"v{index}", partition=0, sequence=index)
    for sequence in range(1, 6):
        replay = producer.produce("t", "DIFFERENT", partition=0, sequence=sequence)
        assert replay.duplicate is True, sequence
        assert replay.offset == sequence
        assert replay.sequence == sequence
        assert (replay.producer_id, replay.epoch) == (producer.producer_id, 0)
    assert broker.high_watermark("t", 0) == 6
    assert [r.value for r in broker.fetch("t", 0, 0).records] == [f"v{i}" for i in range(6)]
    assert producer.next_sequence("t", 0) == 6


def c_window_boundary_and_gap(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    producer = _producer(sluice, broker, idempotent=True)
    for index in range(7):
        producer.produce("t", index, partition=0, sequence=index)
    assert producer.next_sequence("t", 0) == 7
    # window is [2, 6]; 2 is replayable, 1 fell out
    assert producer.produce("t", "dup", partition=0, sequence=2).duplicate is True
    _expect(
        sluice,
        "OutOfOrderSequenceError",
        lambda: producer.produce("t", "stale", partition=0, sequence=1),
    )
    _expect(
        sluice,
        "OutOfOrderSequenceError",
        lambda: producer.produce("t", "gap", partition=0, sequence=9),
    )
    for bad in (-1, "0", 1.5, True):
        _expect(sluice, "ValueError", lambda bad=bad: producer.produce("t", "x", partition=0, sequence=bad))
    assert broker.high_watermark("t", 0) == 7
    assert producer.next_sequence("t", 0) == 7
    accepted = producer.produce("t", "next", partition=0, sequence=7)
    assert (accepted.offset, accepted.sequence, accepted.duplicate) == (7, 7, False)


def c_duplicate_does_not_advance_sequence(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    producer = _producer(sluice, broker, idempotent=True)
    first = producer.produce("t", "a", partition=0)
    assert first.sequence == 0
    replay = producer.produce("t", "a", partition=0, sequence=0)
    assert replay.duplicate is True and replay.offset == 0
    second = producer.produce("t", "b", partition=0)
    assert (second.sequence, second.offset) == (1, 1)
    assert producer.next_sequence("t", 0) == 2
    assert broker.high_watermark("t", 0) == 2


def c_non_idempotent_producer_semantics(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    producer = _producer(sluice, broker)
    _expect(sluice, "ValueError", lambda: producer.produce("t", "x", partition=0, sequence=0))
    first = producer.produce("t", "a", partition=0)
    second = producer.produce("t", "a", partition=0)
    assert (first.sequence, first.duplicate, first.offset) == (None, False, 0)
    assert (second.sequence, second.duplicate, second.offset) == (None, False, 1)
    assert (first.producer_id, first.epoch) == (producer.producer_id, 0)
    assert broker.high_watermark("t", 0) == 2
    plain = _producer(sluice, broker, idempotent=False)
    assert plain.produce("t", "b", partition=0).sequence is None


def c_round_robin_advances_only_on_append(sluice: Any) -> None:
    broker = _fresh(sluice, 3)
    producer = _producer(sluice, broker, idempotent=True)
    first = producer.produce("t", "v0")
    assert (first.partition, first.sequence) == (0, 0)
    assert broker.produce("t", "r1").partition == 1
    assert broker.produce("t", "r2").partition == 2
    # a rejected no-key append must not consume the next round-robin slot
    _expect(sluice, "ValueError", lambda: broker.produce("t", "bad", headers={"a": 1}))
    # the no-key duplicate replay resolves to partition 0 and appends nothing
    replay = producer.produce("t", "v0", sequence=0)
    assert replay.duplicate is True and replay.partition == 0 and replay.offset == 0
    assert broker.high_watermark("t", 0) == 1 and broker.high_watermark("t", 1) == 1
    nxt = producer.produce("t", "v1")
    assert (nxt.partition, nxt.sequence, nxt.duplicate) == (0, 1, False)
    assert broker.produce("t", "r3").partition == 1


def c_independent_producers_and_partitions(sluice: Any) -> None:
    broker = _fresh(sluice, 2, ("u",))
    first = _producer(sluice, broker, idempotent=True)
    second = _producer(sluice, broker, idempotent=True)
    assert first.produce("t", "a", partition=0).sequence == 0
    assert second.produce("t", "b", partition=0).sequence == 0
    assert first.produce("t", "c", partition=1).sequence == 0
    assert second.produce("t", "d", partition=1).sequence == 0
    assert first.produce("u", "e", partition=0).sequence == 0
    replay = first.produce("t", "a", partition=0, sequence=0)
    assert replay.duplicate is True and replay.offset == 0
    replay = second.produce("t", "d", partition=1, sequence=0)
    assert replay.duplicate is True and replay.offset == 1
    assert first.produce("t", "f", partition=0).sequence == 1
    assert second.produce("t", "g", partition=0).sequence == 1


# ---------------------------------------------------------------------------
# transactions (6)
# ---------------------------------------------------------------------------


def c_transaction_lifecycle_and_single_active(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    plain = _producer(sluice, broker)
    _expect(sluice, "TransactionError", lambda: plain.begin_transaction())
    producer = _producer(sluice, broker, transactional=True)
    first = producer.begin_transaction()
    assert first.state == "active"
    _expect(sluice, "InvalidTransactionStateError", lambda: producer.begin_transaction())
    first.produce("t", "a", partition=0)
    first.commit()
    assert first.state == "committed"
    second = producer.begin_transaction()
    assert second.transaction_id > first.transaction_id
    second.produce("t", "b", partition=0)
    second.abort()
    assert second.state == "aborted"
    third = producer.begin_transaction()
    assert third.transaction_id > second.transaction_id
    third.commit()
    assert third.state == "committed"


def c_multi_partition_commit_is_atomic(sluice: Any) -> None:
    broker = _fresh(sluice, 2, ("u",))
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    tx.produce("t", "a", partition=0)
    tx.produce("t", "b", partition=0)
    tx.produce("t", "c", partition=1)
    tx.produce("u", "d", partition=1)
    assert (broker.high_watermark("t", 0), broker.high_watermark("t", 1)) == (2, 1)
    assert broker.high_watermark("u", 1) == 1
    assert [broker.last_stable_offset("t", 0), broker.last_stable_offset("t", 1)] == [0, 0]
    assert broker.last_stable_offset("u", 1) == 0
    for topic, partition in (("t", 0), ("t", 1), ("u", 1)):
        assert broker.fetch(topic, partition, 0, isolation_level="read_committed").records == []
    assert _vals(broker.fetch("t", 0, 0)) == [(0, "a"), (1, "b")]
    tx.commit()
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [
        (0, "a"),
        (1, "b"),
    ]
    assert _vals(broker.fetch("t", 1, 0, isolation_level="read_committed")) == [(0, "c")]
    assert _vals(broker.fetch("u", 1, 0, isolation_level="read_committed")) == [(0, "d")]
    assert broker.last_stable_offset("t", 0) == 2
    assert broker.last_stable_offset("u", 1) == 1


def c_abort_visibility_and_idempotent_abort(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    tx.produce("t", "gone", partition=0)
    tx.abort()
    assert tx.state == "aborted"
    tx.abort()
    assert tx.state == "aborted"
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert page.records == [] and page.next_offset == 1
    assert page.last_stable_offset == 1
    assert [r.value for r in broker.fetch("t", 0, 0).records] == ["gone"]
    _expect(sluice, "InvalidTransactionStateError", lambda: tx.commit())
    fresh = producer.begin_transaction()
    fresh.produce("t", "kept", partition=0)
    fresh.commit()
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(1, "kept")]


def c_transaction_produce_validation(sluice: Any) -> None:
    broker = _fresh(sluice, 2)
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    _expect(sluice, "UnknownTopicError", lambda: tx.produce("missing", "v", partition=0))
    _expect(sluice, "UnknownPartitionError", lambda: tx.produce("t", "v", partition=9))
    _expect(sluice, "ValueError", lambda: tx.produce("t", "v", partition=0, key=7))
    _expect(sluice, "ValueError", lambda: tx.produce("t", "v", partition=0, headers={"a": 1}))
    _expect(sluice, "ValueError", lambda: tx.produce("t", "v", partition=0, timestamp_ms=-1))
    assert broker.high_watermark("t", 0) == 0 and broker.high_watermark("t", 1) == 0
    assert broker.last_stable_offset("t", 0) == 0
    assert tx.state == "active"
    tx.produce("t", "ok", partition=0)
    tx.commit()
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(0, "ok")]


def c_producer_produce_inside_and_outside_transaction(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    producer = _producer(sluice, broker, transactional=True)
    _expect(sluice, "InvalidTransactionStateError", lambda: producer.produce("t", "out", partition=0))
    tx = producer.begin_transaction()
    result = producer.produce("t", "inside", partition=0)
    assert result.producer_id == producer.producer_id
    assert result.sequence == 0
    assert broker.fetch("t", 0, 0, isolation_level="read_committed").records == []
    assert [r.value for r in broker.fetch("t", 0, 0).records] == ["inside"]
    tx.commit()
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(0, "inside")]
    _expect(sluice, "InvalidTransactionStateError", lambda: producer.produce("t", "again", partition=0))
    aborted = producer.begin_transaction()
    aborted.abort()
    _expect(sluice, "InvalidTransactionStateError", lambda: producer.produce("t", "x", partition=0))


def c_state_error_matrix(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    tx.produce("t", "a", partition=0)
    tx.commit()
    for action in (
        lambda: tx.produce("t", "b", partition=0),
        lambda: tx.send_offsets("g", "t", 0, 1),
        lambda: tx.commit(),
        lambda: tx.abort(),
    ):
        _expect(sluice, "InvalidTransactionStateError", action)
    second = producer.begin_transaction()
    second.produce("t", "c", partition=0)
    second.abort()
    for action in (
        lambda: second.produce("t", "d", partition=0),
        lambda: second.send_offsets("g", "t", 0, 1),
        lambda: second.commit(),
    ):
        _expect(sluice, "InvalidTransactionStateError", action)
    second.abort()
    assert second.state == "aborted"
    assert broker.high_watermark("t", 0) == 2
    assert producer.next_sequence("t", 0) == 2
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(0, "a")]


# ---------------------------------------------------------------------------
# visibility, LSO and read_committed fetch (8)
# ---------------------------------------------------------------------------


def c_lso_basic_and_fetch_boundaries(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    broker.produce("t", "r0", partition=0)
    broker.produce("t", "r1", partition=0)
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    tx.produce("t", "pending", partition=0)
    assert broker.high_watermark("t", 0) == 3
    assert broker.last_stable_offset("t", 0) == 2
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _vals(page) == [(0, "r0"), (1, "r1")]
    assert (page.next_offset, page.high_watermark, page.last_stable_offset) == (2, 3, 2)
    at_lso = broker.fetch("t", 0, 2, isolation_level="read_committed")
    assert at_lso.records == [] and at_lso.next_offset == 2
    at_hw = broker.fetch("t", 0, 3, isolation_level="read_committed")
    assert at_hw.records == [] and at_hw.next_offset == 3
    uncommitted = broker.fetch("t", 0, 0)
    assert _vals(uncommitted) == [(0, "r0"), (1, "r1"), (2, "pending")]
    assert uncommitted.last_stable_offset == 2
    tx.commit()
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _vals(page) == [(0, "r0"), (1, "r1"), (2, "pending")]
    assert page.next_offset == 3 and page.last_stable_offset == 3


def c_head_of_line_blocking(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    broker.produce("t", "r0", partition=0)
    slow = _producer(sluice, broker, transactional=True)
    slow_tx = slow.begin_transaction()
    slow_tx.produce("t", "slow", partition=0)
    broker.produce("t", "r2", partition=0)
    fast = _producer(sluice, broker, transactional=True)
    fast_tx = fast.begin_transaction()
    fast_tx.produce("t", "fast", partition=0)
    fast_tx.commit()
    assert broker.high_watermark("t", 0) == 4
    assert broker.last_stable_offset("t", 0) == 1
    for offset, expected_next in ((0, 1), (1, 1), (2, 2), (3, 3), (4, 4)):
        page = broker.fetch("t", 0, offset, isolation_level="read_committed")
        if offset == 0:
            assert _vals(page) == [(0, "r0")]
        else:
            assert page.records == []
        assert page.next_offset == expected_next, (offset, page.next_offset)
    slow_tx.commit()
    assert broker.last_stable_offset("t", 0) == 4
    page = broker.fetch("t", 0, 1, isolation_level="read_committed")
    assert _vals(page) == [(1, "slow"), (2, "r2"), (3, "fast")]
    assert page.next_offset == 4


def c_two_open_transactions_commit_orders(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    first = _producer(sluice, broker, transactional=True).begin_transaction()
    second = _producer(sluice, broker, transactional=True).begin_transaction()
    first.produce("t", "one", partition=0)
    second.produce("t", "two", partition=0)
    broker.produce("t", "raw", partition=0)
    assert broker.last_stable_offset("t", 0) == 0
    second.commit()
    assert broker.last_stable_offset("t", 0) == 0
    assert broker.fetch("t", 0, 0, isolation_level="read_committed").records == []
    first.commit()
    assert broker.last_stable_offset("t", 0) == 3
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [
        (0, "one"),
        (1, "two"),
        (2, "raw"),
    ]


def c_aborted_prefix_skipped_and_next_offset(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    broker.produce("t", "r0", partition=0)
    tx = _producer(sluice, broker, transactional=True).begin_transaction()
    tx.produce("t", "a1", partition=0)
    tx.produce("t", "a2", partition=0)
    tx.abort()
    broker.produce("t", "r3", partition=0)
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _vals(page) == [(0, "r0"), (3, "r3")] and page.next_offset == 4
    page = broker.fetch("t", 0, 1, isolation_level="read_committed")
    assert _vals(page) == [(3, "r3")] and page.next_offset == 4
    page = broker.fetch("t", 0, 1, max_records=1, isolation_level="read_committed")
    assert _vals(page) == [(3, "r3")] and page.next_offset == 4
    zero = broker.fetch("t", 0, 1, max_records=0, isolation_level="read_committed")
    assert zero.records == [] and zero.next_offset == 1
    assert _vals(broker.fetch("t", 0, 1)) == [(1, "a1"), (2, "a2"), (3, "r3")]


def c_read_committed_byte_budget(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    broker.produce("t", "aaaa", partition=0)
    tx = _producer(sluice, broker, transactional=True).begin_transaction()
    tx.produce("t", "bbbbbb", partition=0)
    tx.abort()
    broker.produce("t", "cccc", partition=0)
    broker.produce("t", "dddd", partition=0)
    page = broker.fetch("t", 0, 0, max_bytes=4, isolation_level="read_committed")
    assert _vals(page) == [(0, "aaaa")] and page.next_offset == 2
    page = broker.fetch("t", 0, 1, max_bytes=4, isolation_level="read_committed")
    assert _vals(page) == [(2, "cccc")] and page.next_offset == 3
    page = broker.fetch("t", 0, 1, max_bytes=100, isolation_level="read_committed")
    assert _vals(page) == [(2, "cccc"), (3, "dddd")] and page.next_offset == 4
    page = broker.fetch("t", 0, 0, max_records=2, isolation_level="read_committed")
    assert _vals(page) == [(0, "aaaa"), (2, "cccc")] and page.next_offset == 3


def c_lso_with_bounded_fetch(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    broker.produce("t", "r0", partition=0)
    broker.produce("t", "r1", partition=0)
    tx = _producer(sluice, broker, transactional=True).begin_transaction()
    tx.produce("t", "pending", partition=0)
    broker.produce("t", "r3", partition=0)
    assert broker.last_stable_offset("t", 0) == 2
    page = broker.fetch("t", 0, 0, max_records=1, isolation_level="read_committed")
    assert _vals(page) == [(0, "r0")] and page.next_offset == 1
    page = broker.fetch("t", 0, 0, max_records=5, isolation_level="read_committed")
    assert _vals(page) == [(0, "r0"), (1, "r1")] and page.next_offset == 2
    page = broker.fetch("t", 0, 1, max_records=5, isolation_level="read_committed")
    assert _vals(page) == [(1, "r1")] and page.next_offset == 2
    tx.commit()
    page = broker.fetch("t", 0, 2, isolation_level="read_committed")
    assert _vals(page) == [(2, "pending"), (3, "r3")] and page.next_offset == 4


def c_lso_is_per_partition_and_topic(sluice: Any) -> None:
    broker = _fresh(sluice, 2, ("u",))
    broker.produce("t", "t0", partition=0)
    broker.produce("t", "t1", partition=1)
    broker.produce("u", "u0", partition=0)
    broker.produce("u", "u1", partition=1)
    tx = _producer(sluice, broker, transactional=True).begin_transaction()
    tx.produce("t", "pending-t1", partition=1)
    tx.produce("u", "pending-u0", partition=0)
    assert broker.last_stable_offset("t", 0) == 1
    assert broker.last_stable_offset("t", 1) == 1
    assert broker.last_stable_offset("u", 0) == 1
    assert broker.last_stable_offset("u", 1) == 1
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(0, "t0")]
    assert _vals(broker.fetch("t", 1, 0, isolation_level="read_committed")) == [(0, "t1")]
    assert _vals(broker.fetch("u", 1, 0, isolation_level="read_committed")) == [(0, "u1")]
    assert broker.fetch("t", 1, 1, isolation_level="read_committed").records == []
    assert broker.fetch("u", 0, 1, isolation_level="read_committed").records == []
    tx.commit()
    assert broker.last_stable_offset("t", 1) == 2
    assert broker.last_stable_offset("u", 0) == 2
    assert _vals(broker.fetch("u", 0, 0, isolation_level="read_committed")) == [
        (0, "u0"),
        (1, "pending-u0"),
    ]


def c_read_uncommitted_reports_lso(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    broker.produce("t", "r0", partition=0)
    slow = _producer(sluice, broker, transactional=True).begin_transaction()
    slow.produce("t", "slow", partition=0)
    fast = _producer(sluice, broker, transactional=True).begin_transaction()
    fast.produce("t", "fast", partition=0)
    fast.commit()
    uncommitted = broker.fetch("t", 0, 0)
    assert _vals(uncommitted) == [(0, "r0"), (1, "slow"), (2, "fast")]
    assert uncommitted.last_stable_offset == 1
    committed = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _vals(committed) == [(0, "r0")]
    assert committed.next_offset == 1 and committed.last_stable_offset == 1
    slow.abort()
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [
        (0, "r0"),
        (2, "fast"),
    ]
    assert broker.fetch("t", 0, 0).last_stable_offset == 3


# ---------------------------------------------------------------------------
# offset commits (5)
# ---------------------------------------------------------------------------


def c_staged_offsets_invisible_until_commit(sluice: Any) -> None:
    broker = _fresh(sluice, 2)
    for index in range(2):
        broker.produce("t", index, partition=0)
    broker.produce("t", "p1", partition=1)
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    tx.send_offsets("g1", "t", 0, 2)
    tx.send_offsets("g2", "t", 1, 1)
    assert broker.fetch_committed("g1", "t", 0) is None
    assert broker.fetch_committed("g2", "t", 1) is None
    tx.commit()
    assert broker.fetch_committed("g1", "t", 0) == 2
    assert broker.fetch_committed("g2", "t", 1) == 1


def c_abort_discards_staged_offsets(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    for index in range(3):
        broker.produce("t", index, partition=0)
    broker.commit_offset("g", "t", 0, 1)
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    tx.produce("t", "pending", partition=0)
    tx.send_offsets("g", "t", 0, 3)
    tx.send_offsets("fresh", "t", 0, 2)
    assert broker.fetch_committed("g", "t", 0) == 1
    tx.abort()
    assert broker.fetch_committed("g", "t", 0) == 1
    assert broker.fetch_committed("fresh", "t", 0) is None


def c_staged_offsets_last_write_wins_and_atomic(sluice: Any) -> None:
    broker = _fresh(sluice, 2)
    for index in range(2):
        broker.produce("t", index, partition=0)
    broker.produce("t", "p1", partition=1)
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    tx.send_offsets("g", "t", 0, 1)
    tx.send_offsets("g", "t", 0, 2)
    tx.send_offsets("other", "t", 1, 1)
    broker.commit_offset("g", "t", 0, 0)
    assert broker.fetch_committed("g", "t", 0) == 0
    tx.commit()
    assert broker.fetch_committed("g", "t", 0) == 2
    assert broker.fetch_committed("other", "t", 1) == 1
    broker.commit_offset("g", "t", 0, 1)
    assert broker.fetch_committed("g", "t", 0) == 1


def c_send_offsets_validation(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    broker.produce("t", "only", partition=0)
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    _expect(sluice, "OffsetOutOfRangeError", lambda: tx.send_offsets("g", "t", 0, 2))
    _expect(sluice, "OffsetOutOfRangeError", lambda: tx.send_offsets("g", "t", 0, -1))
    _expect(sluice, "ValueError", lambda: tx.send_offsets("", "t", 0, 1))
    _expect(sluice, "ValueError", lambda: tx.send_offsets("   ", "t", 0, 1))
    _expect(sluice, "UnknownPartitionError", lambda: tx.send_offsets("g", "t", 4, 1))
    _expect(sluice, "UnknownTopicError", lambda: tx.send_offsets("g", "missing", 0, 1))
    assert tx.state == "active"
    assert broker.fetch_committed("g", "t", 0) is None
    tx.send_offsets("g", "t", 0, 1)
    tx.commit()
    assert broker.fetch_committed("g", "t", 0) == 1


def c_timeout_and_fencing_discard_offsets(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    for index in range(2):
        broker.produce("t", index, partition=0)
    timed = _producer(sluice, broker, transactional=True)
    tx = timed.begin_transaction(timeout_ms=100)
    tx.send_offsets("g", "t", 0, 2)
    broker.advance_time(100)
    assert tx.state == "aborted"
    assert broker.fetch_committed("g", "t", 0) is None
    _expect(sluice, "TransactionTimeoutError", lambda: tx.commit())
    fenced = _producer(sluice, broker, transactional=True)
    zombie = fenced.begin_transaction()
    zombie.send_offsets("g", "t", 0, 2)
    newcomer = broker.create_producer(producer_id=fenced.producer_id)
    assert zombie.state == "aborted"
    assert newcomer.epoch == 1
    assert broker.fetch_committed("g", "t", 0) is None
    _expect(sluice, "ProducerFencedError", lambda: zombie.commit())
    fresh = newcomer.begin_transaction()
    fresh.send_offsets("g", "t", 0, 2)
    fresh.commit()
    assert broker.fetch_committed("g", "t", 0) == 2


# ---------------------------------------------------------------------------
# timeouts (3)
# ---------------------------------------------------------------------------


def c_timeout_boundary_exact(sluice: Any) -> None:
    broker = sluice.Broker()
    broker.create_topic("t", 1)
    broker.produce("t", "pre", partition=0)
    producer = _producer(sluice, broker, transactional=True)
    tx = producer.begin_transaction()
    tx.produce("t", "pending", partition=0)
    broker.advance_time(59_999)
    assert tx.state == "active"
    broker.advance_time(1)
    assert tx.state == "aborted"
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _vals(page) == [(0, "pre")] and page.next_offset == 2
    assert broker.last_stable_offset("t", 0) == 2
    _expect(sluice, "TransactionTimeoutError", lambda: tx.commit())
    _expect(sluice, "TransactionTimeoutError", lambda: tx.produce("t", "late", partition=0))
    _expect(sluice, "TransactionTimeoutError", lambda: tx.send_offsets("g", "t", 0, 1))
    tx.abort()
    fresh = producer.begin_transaction()
    fresh.produce("t", "after", partition=0)
    fresh.commit()
    assert _vals(broker.fetch("t", 0, 2, isolation_level="read_committed")) == [(2, "after")]


def c_timeout_override_and_default(sluice: Any) -> None:
    broker = sluice.Broker(transaction_timeout_ms=100)
    broker.create_topic("t", 1)
    producer = _producer(sluice, broker, transactional=True)
    default_tx = producer.begin_transaction()
    default_tx.produce("t", "default", partition=0)
    broker.advance_time(100)
    assert default_tx.state == "aborted"
    for bad in (0, -1, True, "10"):
        _expect(sluice, "ValueError", lambda bad=bad: producer.begin_transaction(timeout_ms=bad))
    custom = producer.begin_transaction(timeout_ms=500)
    custom.produce("t", "custom", partition=0)
    broker.advance_time(499)
    assert custom.state == "active"
    broker.advance_time(1)
    assert custom.state == "aborted"
    _expect(sluice, "TransactionTimeoutError", lambda: custom.commit())


def c_expiry_is_isolated_per_transaction(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    broker.produce("t", "base", partition=0)
    short = _producer(sluice, broker, transactional=True).begin_transaction(timeout_ms=500)
    short.produce("t", "short", partition=0)
    other = _producer(sluice, broker, transactional=True)
    long_tx = other.begin_transaction(timeout_ms=2000)
    long_tx.produce("t", "long", partition=0)
    broker.advance_time(500)
    assert short.state == "aborted"
    assert long_tx.state == "active"
    assert broker.last_stable_offset("t", 0) == 2
    long_tx.commit()
    assert broker.last_stable_offset("t", 0) == 3
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [
        (0, "base"),
        (2, "long"),
    ]
    for bad in (-1, True, "1"):
        _expect(sluice, "ValueError", lambda bad=bad: broker.advance_time(bad))
    before = broker.now_ms
    assert broker.advance_time(0) == before


# ---------------------------------------------------------------------------
# fencing (4)
# ---------------------------------------------------------------------------


def c_takeover_aborts_old_transaction(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    old = _producer(sluice, broker, transactional=True)
    zombie = old.begin_transaction()
    zombie.produce("t", "zombie", partition=0)
    zombie.send_offsets("g", "t", 0, 1)
    assert broker.last_stable_offset("t", 0) == 0
    new = broker.create_producer(producer_id=old.producer_id)
    assert (old.epoch, new.epoch) == (0, 1)
    assert (new.transactional, new.idempotent) == (True, True)
    assert zombie.state == "aborted"
    assert broker.last_stable_offset("t", 0) == 1
    assert broker.fetch_committed("g", "t", 0) is None
    assert broker.fetch("t", 0, 0, isolation_level="read_committed").records == []
    assert [r.value for r in broker.fetch("t", 0, 0).records] == ["zombie"]
    _expect(sluice, "ProducerFencedError", lambda: old.produce("t", "x", partition=0))
    _expect(sluice, "ProducerFencedError", lambda: old.begin_transaction())
    _expect(sluice, "ProducerFencedError", lambda: old.next_sequence("t", 0))
    _expect(sluice, "ProducerFencedError", lambda: zombie.produce("t", "x", partition=0))
    _expect(sluice, "ProducerFencedError", lambda: zombie.send_offsets("g", "t", 0, 1))
    _expect(sluice, "ProducerFencedError", lambda: zombie.commit())
    zombie.abort()
    assert new.next_sequence("t", 0) == 0
    fresh = new.begin_transaction()
    fresh.produce("t", "new", partition=0)
    fresh.commit()
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _vals(page) == [(1, "new")] and page.next_offset == 2


def c_fencing_after_commit_and_sequence_reset(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    old = _producer(sluice, broker, transactional=True)
    tx = old.begin_transaction()
    tx.produce("t", "kept", partition=0)
    tx.commit()
    new = broker.create_producer(producer_id=old.producer_id)
    assert new.epoch == 1
    assert _vals(broker.fetch("t", 0, 0, isolation_level="read_committed")) == [(0, "kept")]
    _expect(sluice, "ProducerFencedError", lambda: old.produce("t", "late", partition=0))
    _expect(sluice, "ProducerFencedError", lambda: tx.produce("t", "late", partition=0))
    _expect(sluice, "ProducerFencedError", lambda: tx.send_offsets("g", "t", 0, 1))
    _expect(sluice, "ProducerFencedError", lambda: tx.commit())
    _expect(sluice, "InvalidTransactionStateError", lambda: tx.abort())
    assert new.next_sequence("t", 0) == 0
    fresh = new.begin_transaction()
    result = fresh.produce("t", "after", partition=0)
    assert (result.offset, result.sequence) == (1, 0)
    fresh.commit()
    assert [r.value for r in broker.fetch("t", 0, 0, isolation_level="read_committed").records] == [
        "kept",
        "after",
    ]


def c_takeover_leaves_other_producers_alone(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    victim = _producer(sluice, broker, transactional=True)
    victim_tx = victim.begin_transaction()
    victim_tx.produce("t", "victim", partition=0)
    bystander = _producer(sluice, broker, transactional=True)
    bystander_tx = bystander.begin_transaction()
    bystander_tx.produce("t", "bystander", partition=0)
    broker.create_producer(producer_id=victim.producer_id)
    assert victim_tx.state == "aborted"
    assert bystander_tx.state == "active"
    broker.produce("t", "raw", partition=0)
    bystander_tx.send_offsets("g", "t", 0, 3)
    bystander_tx.commit()
    assert broker.fetch_committed("g", "t", 0) == 3
    page = broker.fetch("t", 0, 0, isolation_level="read_committed")
    assert _vals(page) == [(1, "bystander"), (2, "raw")]
    assert page.next_offset == 3
    assert broker.last_stable_offset("t", 0) == 3


def c_multiple_takeovers_and_flag_mismatch(sluice: Any) -> None:
    broker = _fresh(sluice, 1)
    sessions = [broker.create_producer(transactional=True)]
    for _ in range(3):
        sessions.append(broker.create_producer(producer_id=sessions[-1].producer_id))
    assert [session.epoch for session in sessions] == [0, 1, 2, 3]
    for session in sessions[:-1]:
        _expect(sluice, "ProducerFencedError", lambda session=session: session.produce("t", "x", partition=0))
    current = sessions[-1]
    tx = current.begin_transaction()
    result = tx.produce("t", "ok", partition=0)
    assert (result.producer_id, result.epoch, result.sequence) == (1, 3, 0)
    _expect(
        sluice,
        "ValueError",
        lambda: broker.create_producer(producer_id=current.producer_id, transactional=False),
    )
    assert current.epoch == 3
    assert tx.produce("t", "still", partition=0).sequence == 1
    tx.commit()
    assert [r.value for r in broker.fetch("t", 0, 0, isolation_level="read_committed").records] == [
        "ok",
        "still",
    ]


# ---------------------------------------------------------------------------
# registry
# ---------------------------------------------------------------------------

CASES: list[tuple[str, str, Case]] = [
    # sessions (4)
    ("sessions", "api_surface", c_api_surface),
    ("sessions", "new_session_flags_and_validation", c_new_session_flags_and_validation),
    ("sessions", "resume_inherits_flags_and_bumps_epoch", c_resume_inherits_flags_and_bumps_epoch),
    ("sessions", "failed_resume_does_not_fence", c_failed_resume_does_not_fence),
    # idempotence (7)
    ("idempotence", "auto_sequence_per_partition", c_auto_sequence_per_partition),
    ("idempotence", "explicit_sequence_accepted", c_explicit_sequence_accepted),
    ("idempotence", "duplicate_within_window_returns_original", c_duplicate_within_window_returns_original),
    ("idempotence", "window_boundary_and_gap", c_window_boundary_and_gap),
    ("idempotence", "duplicate_does_not_advance_sequence", c_duplicate_does_not_advance_sequence),
    ("idempotence", "non_idempotent_producer_semantics", c_non_idempotent_producer_semantics),
    ("idempotence", "round_robin_advances_only_on_append", c_round_robin_advances_only_on_append),
    ("idempotence", "independent_producers_and_partitions", c_independent_producers_and_partitions),
    # transactions (6)
    ("transactions", "lifecycle_and_single_active", c_transaction_lifecycle_and_single_active),
    ("transactions", "multi_partition_commit_is_atomic", c_multi_partition_commit_is_atomic),
    ("transactions", "abort_visibility_and_idempotent_abort", c_abort_visibility_and_idempotent_abort),
    ("transactions", "transaction_produce_validation", c_transaction_produce_validation),
    ("transactions", "producer_produce_inside_and_outside_transaction", c_producer_produce_inside_and_outside_transaction),
    ("transactions", "state_error_matrix", c_state_error_matrix),
    # visibility (8)
    ("visibility", "lso_basic_and_fetch_boundaries", c_lso_basic_and_fetch_boundaries),
    ("visibility", "head_of_line_blocking", c_head_of_line_blocking),
    ("visibility", "two_open_transactions_commit_orders", c_two_open_transactions_commit_orders),
    ("visibility", "aborted_prefix_skipped_and_next_offset", c_aborted_prefix_skipped_and_next_offset),
    ("visibility", "read_committed_byte_budget", c_read_committed_byte_budget),
    ("visibility", "lso_with_bounded_fetch", c_lso_with_bounded_fetch),
    ("visibility", "lso_is_per_partition_and_topic", c_lso_is_per_partition_and_topic),
    ("visibility", "read_uncommitted_reports_lso", c_read_uncommitted_reports_lso),
    # offsets (5)
    ("offsets", "staged_offsets_invisible_until_commit", c_staged_offsets_invisible_until_commit),
    ("offsets", "abort_discards_staged_offsets", c_abort_discards_staged_offsets),
    ("offsets", "staged_offsets_last_write_wins_and_atomic", c_staged_offsets_last_write_wins_and_atomic),
    ("offsets", "send_offsets_validation", c_send_offsets_validation),
    ("offsets", "timeout_and_fencing_discard_offsets", c_timeout_and_fencing_discard_offsets),
    # timeouts (3)
    ("timeouts", "timeout_boundary_exact", c_timeout_boundary_exact),
    ("timeouts", "timeout_override_and_default", c_timeout_override_and_default),
    ("timeouts", "expiry_is_isolated_per_transaction", c_expiry_is_isolated_per_transaction),
    # fencing (4)
    ("fencing", "takeover_aborts_old_transaction", c_takeover_aborts_old_transaction),
    ("fencing", "fencing_after_commit_and_sequence_reset", c_fencing_after_commit_and_sequence_reset),
    ("fencing", "takeover_leaves_other_producers_alone", c_takeover_leaves_other_producers_alone),
    ("fencing", "multiple_takeovers_and_flag_mismatch", c_multiple_takeovers_and_flag_mismatch),
]
