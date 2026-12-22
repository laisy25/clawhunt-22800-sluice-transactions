"""Randomized differential invariants for the Sluice transactional broker.

A deterministic operation stream (seeded) is replayed against both the
submission's public API and the independent slow model in ``oracle.py``.  Every
operation result, every raised exception class, and the observable state
(high watermark, last stable offset, fetches under both isolation levels,
committed offsets, clock) must match exactly after every step.
"""

from __future__ import annotations

import random
from typing import Any, Callable

from oracle import Model

TOPICS = {"t": 3, "u": 2}
GROUPS = ("g1", "g2")
ISOLATIONS = ("read_uncommitted", "read_committed")


class InvariantMismatch(AssertionError):
    """Raised when a submission diverges from the slow reference model."""


def call(fn: Callable[[], Any]) -> tuple[str, Any]:
    """Run ``fn`` and return ``("ok", value)`` or ``("err", class_name)``."""
    try:
        return ("ok", fn())
    except Exception as exc:  # noqa: BLE001 - the class name is the comparison key
        return ("err", type(exc).__name__)


def norm_produce(result: Any) -> tuple[int, bool, int | None]:
    """Normalise a ``ProduceResult`` from the submission or a model tuple."""
    if isinstance(result, tuple):
        return result
    return (result.offset, result.duplicate, result.sequence)


class _Harness:
    """Drive one seeded operation stream against a submission and the model."""

    def __init__(self, sluice: Any, seed: int, ops: int) -> None:
        self.s = sluice
        self.rng = random.Random(seed)
        self.seed = seed
        self.ops = ops
        self.broker = sluice.Broker(transaction_timeout_ms=1000)
        self.model = Model(transaction_timeout_ms=1000)
        for name, count in TOPICS.items():
            self.broker.create_topic(name, count)
            self.model.create_topic(name, count)
        self.current: dict[int, tuple[Any, Any]] = {}
        self.history: list[tuple[int, Any, Any]] = []
        self.txs: list[tuple[int, Any, Any, int]] = []
        self.checks = 0

    # -- plumbing -------------------------------------------------------
    def _fail(self, index: int, label: str, detail: str) -> None:
        raise InvariantMismatch(f"seed={self.seed} op#{index} [{label}]: {detail}")

    def _pick(self, items):
        return items[self.rng.randrange(len(items))]

    def _topic_partition(self):
        topic = self._pick(list(TOPICS))
        return topic, self.rng.randrange(TOPICS[topic])

    def _pick_session(self):
        if not self.history:
            return None
        if self.rng.random() < 0.25:
            _pid, sub_producer, ora_session = self._pick(self.history)
            return (sub_producer, ora_session)
        return self._pick([self.current[pid] for pid in self.current])

    # -- state comparison ----------------------------------------------
    def _compare_state(self, index: int) -> None:
        for topic, count in TOPICS.items():
            for partition in range(count):
                sub_pair = (
                    self.broker.high_watermark(topic, partition),
                    self.broker.last_stable_offset(topic, partition),
                )
                ora_pair = (self.model.hw(topic, partition), self.model.lso(topic, partition))
                self.checks += 2
                if sub_pair != ora_pair:
                    self._fail(
                        index,
                        "state",
                        f"{topic}[{partition}] hw/lso submission={sub_pair} oracle={ora_pair}",
                    )
        topic, partition = self._topic_partition()
        hw = self.model.hw(topic, partition)
        lso = self.model.lso(topic, partition)
        offsets = sorted({0, hw, lso, self.rng.randrange(hw + 1)})
        for offset in offsets:
            max_records = self._pick([0, 1, 3, 100])
            max_bytes = self._pick([None, 4, 12, 100])
            for isolation in ISOLATIONS:
                self._compare_fetch(
                    index, topic, partition, offset, max_records, max_bytes, isolation
                )
        for group in GROUPS:
            self._compare_fetch_committed(index, group, topic, partition)

    def _compare_fetch(
        self,
        index: int,
        topic: str,
        partition: int,
        offset: int,
        max_records: int,
        max_bytes: int | None,
        isolation: str,
    ) -> None:
        sub_out = call(
            lambda: self.broker.fetch(
                topic,
                partition,
                offset,
                max_records=max_records,
                max_bytes=max_bytes,
                isolation_level=isolation,
            )
        )
        ora_out = call(
            lambda: self.model.fetch(topic, partition, offset, max_records, max_bytes, isolation)
        )
        if sub_out[0] == "ok":
            page = sub_out[1]
            sub_out = (
                "ok",
                (
                    [(record.offset, record.value) for record in page.records],
                    page.next_offset,
                    page.high_watermark,
                    page.last_stable_offset,
                ),
            )
        if sub_out != ora_out:
            self._fail(
                index,
                f"fetch {topic}[{partition}]@{offset} mr={max_records} mb={max_bytes} {isolation}",
                f"submission={sub_out!r} oracle={ora_out!r}",
            )
        self.checks += 3

    def _compare_fetch_committed(self, index: int, group: str, topic: str, partition: int) -> None:
        sub_out = call(lambda: self.broker.fetch_committed(group, topic, partition))
        ora_out = call(lambda: self.model.fetch_committed(group, topic, partition))
        if sub_out != ora_out:
            self._fail(
                index,
                f"fetch_committed {group!r} {topic}[{partition}]",
                f"submission={sub_out!r} oracle={ora_out!r}",
            )
        self.checks += 1

    def _compare_next_sequence(self, index: int, pair, topic: str, partition: int) -> None:
        sub_producer, ora_session = pair
        sub_out = call(lambda: sub_producer.next_sequence(topic, partition))
        ora_out = call(lambda: self.model.next_sequence(ora_session, topic, partition))
        if sub_out != ora_out:
            self._fail(
                index,
                f"next_sequence pid={sub_producer.producer_id} {topic}[{partition}]",
                f"submission={sub_out!r} oracle={ora_out!r}",
            )
        self.checks += 1

    # -- operations ------------------------------------------------------
    def op_raw_produce(self, index: int) -> None:
        topic, partition = self._topic_partition()
        value = f"r{index}"
        sub_out = call(lambda: self.broker.produce(topic, value, partition=partition).offset)
        ora_out = call(lambda: self.model.raw_produce(topic, value, partition))
        if sub_out != ora_out:
            self._fail(index, "raw_produce", f"submission={sub_out!r} oracle={ora_out!r}")

    def op_new_producer(self, index: int) -> None:
        roll = self.rng.random()
        kwargs: dict[str, Any]
        if roll < 0.08:
            kwargs = {"transactional": True, "idempotent": False}
        elif roll < 0.45:
            kwargs = {"transactional": True}
        elif roll < 0.65:
            kwargs = {"idempotent": True}
        elif roll < 0.80:
            kwargs = {"transactional": False, "idempotent": True}
        else:
            kwargs = {}

        def normalize(producer):
            return (
                producer.producer_id,
                producer.epoch,
                producer.transactional,
                producer.idempotent,
            )

        ora_out = call(
            lambda: self.model.create_producer(
                transactional=kwargs.get("transactional"),
                idempotent=kwargs.get("idempotent"),
            )
        )
        sub_out = call(lambda: self.broker.create_producer(**kwargs))
        ora_norm = (ora_out[0], normalize(ora_out[1])) if ora_out[0] == "ok" else ora_out
        sub_norm = (sub_out[0], normalize(sub_out[1])) if sub_out[0] == "ok" else sub_out
        if sub_norm != ora_norm:
            self._fail(index, "new_producer", f"submission={sub_norm!r} oracle={ora_norm!r}")
        if ora_out[0] == "ok":
            ora_producer = ora_out[1]
            sub_producer = sub_out[1]
            if not isinstance(sub_producer, self.s.Producer):
                self._fail(index, "new_producer", "result is not a sluice.Producer instance")
            self.current[ora_producer.producer_id] = (sub_producer, ora_producer)
            self.history.append((ora_producer.producer_id, sub_producer, ora_producer))
        self.checks += 1

    def op_resume(self, index: int) -> None:
        if not self.current:
            self.op_new_producer(index)
            return
        roll = self.rng.random()
        if roll < 0.08:
            pid = 999
            kwargs: dict[str, Any] = {}
        else:
            pid = self._pick(list(self.current))
            original = self.current[pid][1]
            if roll < 0.25:
                kwargs = {"transactional": not original.transactional}
            elif roll < 0.45:
                kwargs = {
                    "transactional": original.transactional,
                    "idempotent": original.idempotent,
                }
            else:
                kwargs = {}

        def normalize(producer):
            return (
                producer.producer_id,
                producer.epoch,
                producer.transactional,
                producer.idempotent,
            )

        ora_out = call(lambda: self.model.resume(pid, **kwargs))
        sub_out = call(lambda: self.broker.create_producer(producer_id=pid, **kwargs))
        ora_norm = (ora_out[0], normalize(ora_out[1])) if ora_out[0] == "ok" else ora_out
        sub_norm = (sub_out[0], normalize(sub_out[1])) if sub_out[0] == "ok" else sub_out
        if sub_norm != ora_norm:
            self._fail(index, "resume", f"submission={sub_norm!r} oracle={ora_norm!r}")
        if ora_out[0] == "ok":
            ora_producer = ora_out[1]
            sub_producer = sub_out[1]
            if not isinstance(sub_producer, self.s.Producer):
                self._fail(index, "resume", "result is not a sluice.Producer instance")
            self.current[pid] = (sub_producer, ora_producer)
            self.history.append((pid, sub_producer, ora_producer))
        self.checks += 1

    def op_producer_produce(self, index: int) -> None:
        pair = self._pick_session()
        if pair is None:
            self.op_raw_produce(index)
            return
        sub_producer, ora_session = pair
        topic, partition = self._topic_partition()
        value = f"p{index}"
        if ora_session.idempotent and self.model.current(ora_session):
            expected = self.model.expected(ora_session, topic, partition)
            sequence = self._pick(
                [None, None, None, expected, expected - 1, expected - 2, expected + 1, expected - 6]
            )
        elif ora_session.idempotent:
            sequence = self._pick([None, 0, 1])
        else:
            sequence = self._pick([None, None, None, None, 0])

        sub_out = call(
            lambda: sub_producer.produce(topic, value, partition=partition, sequence=sequence)
        )
        ora_out = call(
            lambda: self.model.producer_produce(ora_session, topic, value, partition, sequence)
        )
        sub_norm = (sub_out[0], norm_produce(sub_out[1])) if sub_out[0] == "ok" else sub_out
        ora_norm = (ora_out[0], norm_produce(ora_out[1])) if ora_out[0] == "ok" else ora_out
        if sub_norm != ora_norm:
            self._fail(
                index,
                f"producer.produce pid={sub_producer.producer_id} seq={sequence}",
                f"submission={sub_norm!r} oracle={ora_norm!r}",
            )
        self.checks += 1

    def op_begin(self, index: int) -> None:
        transactional = [item for item in self.history if item[2].transactional]
        if transactional and self.rng.random() < 0.85:
            _pid, sub_producer, ora_session = self._pick(transactional)
        else:
            pair = self._pick_session()
            if pair is None:
                self.op_new_producer(index)
                return
            sub_producer, ora_session = pair
        timeout = self._pick([None, None, 200, 800, 2000])
        if self.rng.random() < 0.06:
            timeout = self._pick([0, -5, True])
        ora_out = call(lambda: self.model.begin(ora_session, timeout_ms=timeout))
        sub_out = call(lambda: sub_producer.begin_transaction(timeout_ms=timeout))
        ora_norm = (
            ("ok", ora_out[1].tx_id, ora_out[1].state) if ora_out[0] == "ok" else ora_out
        )
        sub_norm = (
            ("ok", sub_out[1].transaction_id, str(sub_out[1].state.value))
            if sub_out[0] == "ok"
            else sub_out
        )
        if sub_norm != ora_norm:
            self._fail(index, "begin_transaction", f"submission={sub_norm!r} oracle={ora_norm!r}")
        if ora_out[0] == "ok":
            sub_tx = sub_out[1]
            ora_tx = ora_out[1]
            if not isinstance(sub_tx, self.s.Transaction):
                self._fail(index, "begin_transaction", "result is not a sluice.Transaction instance")
            self.txs.append((ora_tx.tx_id, sub_tx, ora_tx, ora_session.producer_id))
        self.checks += 1

    def op_tx_produce(self, index: int) -> None:
        if not self.txs:
            self.op_begin(index)
            return
        tx_id, sub_tx, ora_tx, pid = self._pick(self.txs)
        topic, partition = self._topic_partition()
        value = f"x{index}"
        current_pair = self.current.get(pid)
        oracle_session = current_pair[1] if current_pair else None
        if oracle_session is not None and oracle_session.idempotent:
            expected = self.model.expected(oracle_session, topic, partition)
            sequence = self._pick([None, None, None, expected, expected - 1, expected + 2])
        else:
            sequence = None

        sub_out = call(
            lambda: sub_tx.produce(topic, value, partition=partition, sequence=sequence)
        )
        ora_out = call(lambda: self.model.tx_produce(ora_tx, topic, value, partition, sequence))
        sub_norm = (sub_out[0], norm_produce(sub_out[1])) if sub_out[0] == "ok" else sub_out
        ora_norm = (ora_out[0], norm_produce(ora_out[1])) if ora_out[0] == "ok" else ora_out
        if sub_norm != ora_norm:
            self._fail(
                index,
                f"tx{tx_id}.produce seq={sequence}",
                f"submission={sub_norm!r} oracle={ora_norm!r}",
            )
        self.checks += 1

    def op_tx_send_offsets(self, index: int) -> None:
        if not self.txs:
            self.op_begin(index)
            return
        tx_id, sub_tx, ora_tx, _pid = self._pick(self.txs)
        topic, partition = self._topic_partition()
        group = self._pick(["g1", "g2", "g1", "g2", ""])
        hw = self.model.hw(topic, partition)
        roll = self.rng.random()
        if roll < 0.55:
            offset = hw
        elif roll < 0.85:
            offset = self.rng.randrange(hw + 1)
        else:
            offset = hw + 1
        sub_out = call(lambda: sub_tx.send_offsets(group, topic, partition, offset))
        ora_out = call(lambda: self.model.tx_send_offsets(ora_tx, group, topic, partition, offset))
        if sub_out != ora_out:
            self._fail(
                index,
                f"tx{tx_id}.send_offsets {group!r} {topic}[{partition}]={offset}",
                f"submission={sub_out!r} oracle={ora_out!r}",
            )
        self.checks += 1

    def op_tx_commit(self, index: int) -> None:
        if not self.txs:
            self.op_begin(index)
            return
        tx_id, sub_tx, ora_tx, _pid = self._pick(self.txs)
        sub_out = call(lambda: sub_tx.commit())
        ora_out = call(lambda: self.model.commit(ora_tx))
        if sub_out != ora_out:
            self._fail(
                index,
                f"tx{tx_id}.commit",
                f"submission={sub_out!r} oracle={ora_out!r}",
            )
        self.checks += 1

    def op_tx_abort(self, index: int) -> None:
        if not self.txs:
            self.op_begin(index)
            return
        tx_id, sub_tx, ora_tx, _pid = self._pick(self.txs)
        sub_out = call(lambda: sub_tx.abort())
        ora_out = call(lambda: self.model.abort(ora_tx))
        if sub_out != ora_out:
            self._fail(
                index,
                f"tx{tx_id}.abort",
                f"submission={sub_out!r} oracle={ora_out!r}",
            )
        self.checks += 1

    def op_advance(self, index: int) -> None:
        ms = self._pick([0, 50, 150, 300, 600, 1000, 1500])
        sub_out = call(lambda: self.broker.advance_time(ms))
        ora_out = call(lambda: self.model.advance(ms))
        if sub_out != ora_out:
            self._fail(
                index,
                f"advance_time({ms})",
                f"submission={sub_out!r} oracle={ora_out!r}",
            )
        self.checks += 1

    def op_next_sequence(self, index: int) -> None:
        pair = self._pick_session()
        if pair is None:
            self.op_new_producer(index)
            return
        topic, partition = self._topic_partition()
        self._compare_next_sequence(index, pair, topic, partition)

    def op_fetch(self, index: int) -> None:
        topic, partition = self._topic_partition()
        hw = self.model.hw(topic, partition)
        lso = self.model.lso(topic, partition)
        offset = self._pick([0, lso, hw, self.rng.randrange(hw + 1), hw + 1])
        max_records = self._pick([0, 1, 3, 100])
        max_bytes = self._pick([None, 4, 12, 100])
        isolation = self._pick(list(ISOLATIONS) + ["bogus"])
        self._compare_fetch(index, topic, partition, offset, max_records, max_bytes, isolation)

    def op_fetch_committed(self, index: int) -> None:
        topic, partition = self._topic_partition()
        group = self._pick(["g1", "g2", ""])
        self._compare_fetch_committed(index, group, topic, partition)

    # -- entry point -----------------------------------------------------
    def run(self) -> dict[str, Any]:
        schedule = [
            (self.op_raw_produce, 16),
            (self.op_new_producer, 8),
            (self.op_resume, 8),
            (self.op_producer_produce, 20),
            (self.op_begin, 8),
            (self.op_tx_produce, 20),
            (self.op_tx_send_offsets, 10),
            (self.op_tx_commit, 6),
            (self.op_tx_abort, 5),
            (self.op_advance, 7),
            (self.op_next_sequence, 5),
            (self.op_fetch, 12),
            (self.op_fetch_committed, 5),
        ]
        total_weight = sum(weight for _, weight in schedule)
        for index in range(self.ops):
            roll = self.rng.randrange(total_weight)
            for operation, weight in schedule:
                roll -= weight
                if roll < 0:
                    operation(index)
                    break
            self._compare_state(index)
        return {
            "seed": self.seed,
            "ops": self.ops,
            "checks": self.checks,
            "producers": len(self.history),
            "transactions": len(self.txs),
        }


def run_invariants(sluice: Any, seeds: tuple[int, ...], ops: int) -> list[dict[str, Any]]:
    """Run every seed; return summaries or raise ``InvariantMismatch``."""
    return [_Harness(sluice, seed, ops).run() for seed in seeds]
