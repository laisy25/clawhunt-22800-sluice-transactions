"""Independent slow reference model of the Sluice contract.

Used only by the randomized differential invariants.  It deliberately uses the
simplest possible data structures (plain lists, linear scans, no indexes) and
re-derives the last stable offset by scanning open transactions, so that it
shares no implementation structure with a fast or index-based submission.
"""

from __future__ import annotations

import zlib

DEDUP_WINDOW = 5
_PENDING = "pending"
_COMMITTED = "committed"
_ABORTED = "aborted"


class OutOfOrderSequenceError(Exception):
    """Model-side mirror of ``sluice.OutOfOrderSequenceError``."""


class ProducerFencedError(Exception):
    """Model-side mirror of ``sluice.ProducerFencedError``."""


class UnknownProducerError(Exception):
    """Model-side mirror of ``sluice.UnknownProducerError``."""


class UnknownTopicError(Exception):
    """Model-side mirror of ``sluice.UnknownTopicError``."""


class UnknownPartitionError(Exception):
    """Model-side mirror of ``sluice.UnknownPartitionError``."""


class OffsetOutOfRangeError(Exception):
    """Model-side mirror of ``sluice.OffsetOutOfRangeError``."""


class TransactionError(Exception):
    """Model-side mirror of ``sluice.TransactionError``."""


class InvalidTransactionStateError(TransactionError):
    """Model-side mirror of ``sluice.InvalidTransactionStateError``."""


class TransactionTimeoutError(TransactionError):
    """Model-side mirror of ``sluice.TransactionTimeoutError``."""


class Session:
    """One producer session ``(producer_id, epoch)``."""

    def __init__(self, producer_id: int, epoch: int, transactional: bool, idempotent: bool) -> None:
        self.producer_id = producer_id
        self.epoch = epoch
        self.transactional = transactional
        self.idempotent = idempotent
        self.sequences: dict[tuple[str, int], list] = {}
        self.active_tx: Tx | None = None


class Tx:
    """One transaction; every record and staged offset is kept in plain lists."""

    def __init__(self, tx_id: int, session: Session, started_at: int, timeout_ms: int) -> None:
        self.tx_id = tx_id
        self.session = session
        self.started_at = started_at
        self.deadline = started_at + timeout_ms
        self.state = "active"
        self.reason: str | None = None
        self.records: list[tuple[str, int, int]] = []
        self.staged: list[tuple[str, str, int, int]] = []


class Model:
    """Slow, independent implementation of ``docs/SPEC.md``."""

    def __init__(self, transaction_timeout_ms: int = 60_000) -> None:
        self.transaction_timeout_ms = transaction_timeout_ms
        self.now_ms = 0
        self.counts: dict[str, int] = {}
        self.logs: dict[tuple[str, int], list[list]] = {}
        self.offsets: dict[tuple[str, str, int], int] = {}
        self.sessions: dict[int, Session] = {}
        self.txs: dict[int, Tx] = {}
        self._next_pid = 1
        self._next_tx = 1

    # -- helpers ---------------------------------------------------------
    def _part(self, topic: str, partition: int) -> list[list]:
        if topic not in self.counts:
            raise UnknownTopicError(topic)
        if not isinstance(partition, int) or isinstance(partition, bool):
            raise UnknownPartitionError(partition)
        if partition < 0 or partition >= self.counts[topic]:
            raise UnknownPartitionError(partition)
        return self.logs[(topic, partition)]

    def _log(self, topic: str, partition: int) -> list[list]:
        if topic not in self.counts:
            raise UnknownTopicError(topic)
        if not isinstance(partition, int) or isinstance(partition, bool):
            raise UnknownPartitionError(partition)
        if partition < 0 or partition >= self.counts[topic]:
            raise UnknownPartitionError(partition)
        return self.logs[(topic, partition)]

    def hw(self, topic: str, partition: int) -> int:
        return len(self._log(topic, partition))

    def lso(self, topic: str, partition: int) -> int:
        log = self._log(topic, partition)
        opening = []
        for tx in self.txs.values():
            if tx.state != "active":
                continue
            for item_topic, item_partition, offset in tx.records:
                if item_topic == topic and item_partition == partition:
                    opening.append(offset)
                    break
        return min(opening) if opening else len(log)

    def create_topic(self, name: str, partitions: int) -> None:
        self.counts[name] = partitions
        for partition in range(partitions):
            self.logs[(name, partition)] = []

    def advance(self, ms: int) -> int:
        if not isinstance(ms, int) or isinstance(ms, bool) or ms < 0:
            raise ValueError("ms")
        self.now_ms += ms
        for tx_id in sorted(self.txs):
            tx = self.txs[tx_id]
            if tx.state == "active" and self.now_ms >= tx.deadline:
                self._abort(tx, "timeout")
        return self.now_ms

    # -- sessions --------------------------------------------------------
    def create_producer(self, transactional=None, idempotent=None):
        for name, value in (("transactional", transactional), ("idempotent", idempotent)):
            if value is not None and not isinstance(value, bool):
                raise ValueError(name)
        tx_flag = bool(transactional)
        idem = idempotent if idempotent is not None else tx_flag
        if tx_flag and not idem:
            raise ValueError("transactional producers must be idempotent")
        session = Session(self._next_pid, 0, tx_flag, idem)
        self.sessions[session.producer_id] = session
        self._next_pid += 1
        return session

    def current(self, session: Session) -> bool:
        return self.sessions.get(session.producer_id) is session

    def resume(self, producer_id, transactional=None, idempotent=None):
        if not isinstance(producer_id, int) or isinstance(producer_id, bool):
            raise ValueError("producer_id")
        old = self.sessions.get(producer_id)
        if old is None:
            raise UnknownProducerError(producer_id)
        for name, value, original in (
            ("transactional", transactional, old.transactional),
            ("idempotent", idempotent, old.idempotent),
        ):
            if value is None:
                continue
            if not isinstance(value, bool):
                raise ValueError(name)
            if value != original:
                raise ValueError(name)
        if old.active_tx is not None and old.active_tx.state == "active":
            self._abort(old.active_tx, "fenced")
        new = Session(producer_id, old.epoch + 1, old.transactional, old.idempotent)
        self.sessions[producer_id] = new
        return new

    def expected(self, session: Session, topic: str, partition: int) -> int:
        state = session.sequences.get((topic, partition))
        return 0 if state is None else state[0]

    # -- produce ---------------------------------------------------------
    def _check_sequence(self, session: Session, topic: str, partition: int, sequence):
        if not session.idempotent:
            if sequence is not None:
                raise ValueError("sequence")
            return None, False, None
        state = session.sequences.get((topic, partition), [0, {}])
        if sequence is None:
            return state[0], False, None
        if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 0:
            raise ValueError("sequence")
        if sequence == state[0]:
            return sequence, False, None
        if sequence in state[1]:
            return sequence, True, state[1][sequence]
        raise OutOfOrderSequenceError(sequence)

    def _accept_sequence(self, session: Session, topic: str, partition: int, seq: int, offset: int):
        state = session.sequences.setdefault((topic, partition), [0, {}])
        state[0] = seq + 1
        state[1][seq] = offset
        cutoff = state[0] - DEDUP_WINDOW
        for stale in [key for key in state[1] if key < cutoff]:
            del state[1][stale]

    def _raw_append(self, topic: str, partition: int, value, tx: Tx | None) -> int:
        log = self._log(topic, partition)
        offset = len(log)
        log.append([value, _PENDING if tx is not None else _COMMITTED, tx.tx_id if tx else None])
        if tx is not None:
            tx.records.append((topic, partition, offset))
        return offset

    def raw_produce(self, topic: str, value, partition: int) -> int:
        self._log(topic, partition)
        return self._raw_append(topic, partition, value, None)

    def _produce(self, session: Session, tx: Tx | None, topic: str, value, partition: int, sequence):
        if tx is None and session.transactional:
            raise InvalidTransactionStateError("no active transaction")
        self._log(topic, partition)
        seq, duplicate, original = self._check_sequence(session, topic, partition, sequence)
        if duplicate:
            return (original, True, seq)
        offset = self._raw_append(topic, partition, value, tx)
        if seq is not None:
            self._accept_sequence(session, topic, partition, seq, offset)
        return (offset, False, seq)

    def producer_produce(self, session: Session, topic: str, value, partition: int, sequence):
        if not self.current(session):
            raise ProducerFencedError("fenced")
        if session.transactional:
            tx = session.active_tx
            if tx is None or tx.state != "active":
                raise InvalidTransactionStateError("no active transaction")
            if self.now_ms >= tx.deadline:
                self._abort(tx, "timeout")
                raise TransactionTimeoutError("timeout")
            return self._produce(session, tx, topic, value, partition, sequence)
        return self._produce(session, None, topic, value, partition, sequence)

    def next_sequence(self, session: Session, topic: str, partition: int) -> int:
        if not self.current(session):
            raise ProducerFencedError("fenced")
        if not session.idempotent:
            raise ValueError("not idempotent")
        self._log(topic, partition)
        return self.expected(session, topic, partition)

    # -- transactions ----------------------------------------------------
    def begin(self, session: Session, timeout_ms=None):
        if not self.current(session):
            raise ProducerFencedError("fenced")
        if not session.transactional:
            raise TransactionError("not transactional")
        if session.active_tx is not None and session.active_tx.state == "active":
            raise InvalidTransactionStateError("already active")
        if timeout_ms is None:
            timeout = self.transaction_timeout_ms
        else:
            if not isinstance(timeout_ms, int) or isinstance(timeout_ms, bool) or timeout_ms <= 0:
                raise ValueError("timeout_ms")
            timeout = timeout_ms
        tx = Tx(self._next_tx, session, self.now_ms, timeout)
        self._next_tx += 1
        self.txs[tx.tx_id] = tx
        session.active_tx = tx
        return tx

    def _usable(self, session: Session, tx: Tx) -> None:
        if not self.current(session):
            self._abort(tx, "fenced")
            raise ProducerFencedError("fenced")
        if tx.state == "active":
            if self.now_ms >= tx.deadline:
                self._abort(tx, "timeout")
                raise TransactionTimeoutError("timeout")
            return
        if tx.state == "committed":
            raise InvalidTransactionStateError("committed")
        if tx.reason == "timeout":
            raise TransactionTimeoutError("timeout")
        if tx.reason == "fenced":
            raise ProducerFencedError("fenced")
        raise InvalidTransactionStateError("aborted")

    def tx_produce(self, tx: Tx, topic: str, value, partition: int, sequence):
        self._usable(tx.session, tx)
        return self._produce(tx.session, tx, topic, value, partition, sequence)

    def tx_send_offsets(self, tx: Tx, group: str, topic: str, partition: int, offset: int):
        self._usable(tx.session, tx)
        if not isinstance(group, str) or not group.strip():
            raise ValueError("group")
        log = self._log(topic, partition)
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0 or offset > len(log):
            raise OffsetOutOfRangeError(offset)
        tx.staged = [item for item in tx.staged if item[:3] != (group, topic, partition)]
        tx.staged.append((group, topic, partition, offset))

    def commit(self, tx: Tx) -> None:
        self._usable(tx.session, tx)
        for topic, partition, offset in tx.records:
            self.logs[(topic, partition)][offset][1] = _COMMITTED
        for group, topic, partition, offset in tx.staged:
            self.offsets[(group, topic, partition)] = offset
        tx.state = "committed"
        tx.reason = None
        if tx.session.active_tx is tx:
            tx.session.active_tx = None

    def abort(self, tx: Tx) -> None:
        if tx.state == "committed":
            raise InvalidTransactionStateError("committed")
        if tx.state == "aborted":
            return
        if not self.current(tx.session):
            self._abort(tx, "fenced")
            raise ProducerFencedError("fenced")
        if self.now_ms >= tx.deadline:
            self._abort(tx, "timeout")
            return
        self._abort(tx, "abort")

    def _abort(self, tx: Tx, reason: str) -> None:
        if tx.state != "active":
            return
        for topic, partition, offset in tx.records:
            self.logs[(topic, partition)][offset][1] = _ABORTED
        tx.staged = []
        tx.state = "aborted"
        tx.reason = reason
        if tx.session.active_tx is tx:
            tx.session.active_tx = None

    # -- reads -----------------------------------------------------------
    def fetch(self, topic: str, partition: int, offset: int, max_records: int, max_bytes, isolation: str):
        if isolation not in ("read_uncommitted", "read_committed"):
            raise ValueError("isolation")
        if not isinstance(max_records, int) or isinstance(max_records, bool) or max_records < 0:
            raise ValueError("max_records")
        if max_bytes is not None and (
            not isinstance(max_bytes, int) or isinstance(max_bytes, bool) or max_bytes < 0
        ):
            raise ValueError("max_bytes")
        log = self._log(topic, partition)
        high = len(log)
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0 or offset > high:
            raise OffsetOutOfRangeError(offset)
        lso = self.lso(topic, partition)
        records = []
        used = 0
        pos = offset
        if isolation == "read_committed":
            if pos < lso:
                while pos < lso and len(records) < max_records:
                    item = log[pos]
                    if item[1] == _ABORTED:
                        pos += 1
                        continue
                    size = payload(item[0])
                    if max_bytes is not None and records and used + size > max_bytes:
                        break
                    records.append((pos, item[0]))
                    used += size
                    pos += 1
        else:
            while pos < high and len(records) < max_records:
                item = log[pos]
                size = payload(item[0])
                if max_bytes is not None and records and used + size > max_bytes:
                    break
                records.append((pos, item[0]))
                used += size
                pos += 1
        return (records, pos, high, lso)

    def fetch_committed(self, group: str, topic: str, partition: int):
        if not isinstance(group, str) or not group.strip():
            raise ValueError("group")
        self._log(topic, partition)
        return self.offsets.get((group, topic, partition))


def payload(value) -> int:
    """Byte size charged for a payload (mirror of ``sluice.payload_size``)."""
    if isinstance(value, str):
        return len(value.encode("utf-8"))
    if isinstance(value, (bytes, bytearray)):
        return len(value)
    return 0


def key_partition(key, partitions: int) -> int:
    """CRC32 key partitioning (mirror of the broker's resolution rule)."""
    raw = key if isinstance(key, bytes) else key.encode("utf-8")
    return zlib.crc32(raw) % partitions
