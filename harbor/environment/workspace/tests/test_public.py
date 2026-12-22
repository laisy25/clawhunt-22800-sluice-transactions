"""Public regression suite for the Sluice baseline.

These tests are protected: they must keep passing after the transactional
messaging feature is implemented.  They exercise only the baseline behaviour
described in sections 1-2 of ``docs/SPEC.md``.
"""

from __future__ import annotations

import zlib

import pytest

from sluice import (
    Broker,
    OffsetOutOfRangeError,
    TopicExistsError,
    UnknownPartitionError,
    UnknownTopicError,
    payload_size,
)


@pytest.fixture()
def broker() -> Broker:
    """Return a broker with a few single- and multi-partition topics."""
    b = Broker()
    b.create_topic("orders", partitions=4)
    b.create_topic("events")
    return b


# ---------------------------------------------------------------------------
# topics
# ---------------------------------------------------------------------------


def test_create_and_list_topics(broker: Broker) -> None:
    assert broker.list_topics() == ["events", "orders"]
    assert broker.partition_count("orders") == 4
    assert broker.partition_count("events") == 1


def test_duplicate_topic_raises(broker: Broker) -> None:
    with pytest.raises(TopicExistsError):
        broker.create_topic("orders", partitions=2)


@pytest.mark.parametrize("name", ["", "   ", None, 7])
def test_invalid_topic_name(broker: Broker, name: object) -> None:
    with pytest.raises(ValueError):
        broker.create_topic(name)  # type: ignore[arg-type]


@pytest.mark.parametrize("count", [0, -1, True, "2", 1.5])
def test_invalid_partition_count(broker: Broker, count: object) -> None:
    with pytest.raises(ValueError):
        broker.create_topic("bad", partitions=count)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# append
# ---------------------------------------------------------------------------


def test_raw_produce_assigns_sequential_offsets(broker: Broker) -> None:
    first = broker.produce("events", "hello")
    second = broker.produce("events", "world")
    assert (first.topic, first.partition, first.offset) == ("events", 0, 0)
    assert (second.topic, second.partition, second.offset) == ("events", 0, 1)
    assert first.duplicate is False and first.sequence is None
    assert first.producer_id is None and first.epoch is None


def test_records_keep_value_key_headers_and_timestamp(broker: Broker) -> None:
    broker.advance_time(250)
    headers = {"trace": "abc", "source": "public-test"}
    result = broker.produce("events", {"n": 1}, key="k", headers=headers, timestamp_ms=99)
    headers["trace"] = "mutated"
    page = broker.fetch("events", 0, 0)
    assert page.next_offset == 1
    assert page.high_watermark == 1
    assert page.last_stable_offset == 1
    record = page.records[0]
    assert record.offset == result.offset
    assert record.value == {"n": 1}
    assert record.key == "k"
    assert record.headers == {"trace": "abc", "source": "public-test"}
    assert record.timestamp_ms == 99
    second = broker.produce("events", "now")
    assert broker.fetch("events", 0, 1).records[0].timestamp_ms == 250
    assert second.offset == 1


def test_partition_resolution_by_key(broker: Broker) -> None:
    for key in ("alpha", b"beta", "gamma"):
        result = broker.produce("orders", key, key=key)
        raw = key if isinstance(key, bytes) else key.encode("utf-8")
        assert result.partition == zlib.crc32(raw) % 4


def test_explicit_partition_wins_over_key(broker: Broker) -> None:
    result = broker.produce("orders", "v", key="alpha", partition=3)
    assert result.partition == 3
    assert broker.high_watermark("orders", 3) == 1
    assert broker.high_watermark("orders", 0) == 0


def test_round_robin_without_key(broker: Broker) -> None:
    partitions = [broker.produce("orders", i).partition for i in range(6)]
    assert partitions == [0, 1, 2, 3, 0, 1]
    # explicit partitions and keyed appends do not advance the round-robin counter
    broker.produce("orders", "x", partition=2)
    broker.produce("orders", "y", key="alpha")
    assert broker.produce("orders", "z").partition == 2


def test_unknown_topic_and_partition_errors(broker: Broker) -> None:
    with pytest.raises(UnknownTopicError):
        broker.produce("missing", "v")
    with pytest.raises(UnknownPartitionError):
        broker.produce("events", "v", partition=1)
    with pytest.raises(UnknownPartitionError):
        broker.produce("orders", "v", partition=-1)
    with pytest.raises(UnknownPartitionError):
        broker.high_watermark("orders", 9)
    with pytest.raises(UnknownTopicError):
        broker.last_stable_offset("missing", 0)


@pytest.mark.parametrize("key", [1, 2.5, ["a"]])
def test_invalid_key_type(broker: Broker, key: object) -> None:
    with pytest.raises(ValueError):
        broker.produce("orders", "v", key=key)  # type: ignore[arg-type]


@pytest.mark.parametrize("headers", [{"a": 1}, {"a": b"x"}, ["a"], "a=1"])
def test_invalid_headers(broker: Broker, headers: object) -> None:
    with pytest.raises(ValueError):
        broker.produce("events", "v", headers=headers)  # type: ignore[arg-type]


@pytest.mark.parametrize("timestamp", [-1, "now", True])
def test_invalid_timestamp(broker: Broker, timestamp: object) -> None:
    with pytest.raises(ValueError):
        broker.produce("events", "v", timestamp_ms=timestamp)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# fetch
# ---------------------------------------------------------------------------


def test_fetch_returns_records_in_offset_order(broker: Broker) -> None:
    for i in range(5):
        broker.produce("events", f"m{i}")
    page = broker.fetch("events", 0, 1, max_records=2)
    assert [(r.offset, r.value) for r in page.records] == [(1, "m1"), (2, "m2")]
    assert page.next_offset == 3
    assert page.high_watermark == 5
    tail = broker.fetch("events", 0, 3)
    assert [r.value for r in tail.records] == ["m3", "m4"]
    assert tail.next_offset == 5


def test_fetch_at_high_watermark_is_empty(broker: Broker) -> None:
    broker.produce("events", "only")
    page = broker.fetch("events", 0, 1)
    assert page.records == []
    assert page.next_offset == 1
    assert page.high_watermark == 1


def test_fetch_max_records_zero(broker: Broker) -> None:
    broker.produce("events", "a")
    page = broker.fetch("events", 0, 0, max_records=0)
    assert page.records == []
    assert page.next_offset == 0


def test_fetch_max_bytes_budget(broker: Broker) -> None:
    for value in ("aaaa", "bbbb", "cccc"):
        broker.produce("events", value)
    page = broker.fetch("events", 0, 0, max_bytes=8)
    assert [r.value for r in page.records] == ["aaaa", "bbbb"]
    assert page.next_offset == 2
    tiny = broker.fetch("events", 0, 0, max_bytes=1)
    assert [r.value for r in tiny.records] == ["aaaa"]  # at least one record
    assert tiny.next_offset == 1


def test_fetch_offset_validation(broker: Broker) -> None:
    broker.produce("events", "a")
    for bad in (-1, 2, True, "0"):
        with pytest.raises(OffsetOutOfRangeError):
            broker.fetch("events", 0, bad)  # type: ignore[arg-type]


def test_fetch_unknown_isolation_and_limits(broker: Broker) -> None:
    with pytest.raises(ValueError):
        broker.fetch("events", 0, 0, isolation_level="eventual")
    with pytest.raises(ValueError):
        broker.fetch("events", 0, 0, max_records=-1)
    with pytest.raises(ValueError):
        broker.fetch("events", 0, 0, max_bytes=-1)


def test_payload_size_rules() -> None:
    assert payload_size("abc") == 3
    assert payload_size("你好") == 6
    assert payload_size(b"12345") == 5
    assert payload_size(bytearray(b"12")) == 2
    assert payload_size({"a": 1}) == 0
    assert payload_size(None) == 0


# ---------------------------------------------------------------------------
# consumer-group offsets and clock
# ---------------------------------------------------------------------------


def test_commit_and_fetch_committed(broker: Broker) -> None:
    for i in range(3):
        broker.produce("events", f"m{i}")
    assert broker.fetch_committed("g1", "events", 0) is None
    broker.commit_offset("g1", "events", 0, 2)
    assert broker.fetch_committed("g1", "events", 0) == 2
    broker.commit_offset("g1", "events", 0, 1)  # rewinding is allowed
    assert broker.fetch_committed("g1", "events", 0) == 1
    assert broker.fetch_committed("g2", "events", 0) is None


def test_offset_commit_validation(broker: Broker) -> None:
    broker.produce("events", "a")
    for bad in (-1, 2, True, "1"):
        with pytest.raises(OffsetOutOfRangeError):
            broker.commit_offset("g", "events", 0, bad)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        broker.commit_offset("", "events", 0, 0)
    with pytest.raises(UnknownPartitionError):
        broker.commit_offset("g", "events", 3, 0)
    with pytest.raises(UnknownTopicError):
        broker.fetch_committed("g", "missing", 0)


def test_advance_time(broker: Broker) -> None:
    assert broker.now_ms == 0
    assert broker.advance_time(150) == 150
    assert broker.advance_time(0) == 150
    assert broker.now_ms == 150
    with pytest.raises(ValueError):
        broker.advance_time(-1)
    with pytest.raises(ValueError):
        broker.advance_time(True)


def test_broker_timeout_validation() -> None:
    assert Broker(transaction_timeout_ms=5_000).transaction_timeout_ms == 5_000
    for bad in (0, -5, True, 1.5, "100"):
        with pytest.raises(ValueError):
            Broker(transaction_timeout_ms=bad)  # type: ignore[arg-type]


def test_last_stable_offset_without_transactions(broker: Broker) -> None:
    broker.produce("events", "a")
    broker.produce("events", "b")
    assert broker.last_stable_offset("events", 0) == 2
    assert broker.fetch("events", 0, 0).last_stable_offset == 2
