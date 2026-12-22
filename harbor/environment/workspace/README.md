# Sluice — in-process partitioned message broker

Sluice is a small, dependency-free, single-threaded message broker used as the
base for a transactional-messaging feature task.  It exposes topics,
partitions, append-only logs, consumer-group offsets and a deterministic broker
clock.

## Layout

```
sluice/
  __init__.py      public exports (Broker, Producer, Transaction, models, errors)
  broker.py        topics, partition logs, raw produce/fetch, offset commits, clock
  model.py         Record, ProduceResult, FetchResult, TransactionState
  errors.py        exception hierarchy
  transaction.py   Producer / Transaction skeleton (feature to implement)
docs/SPEC.md       authoritative contract: baseline rules + feature specification
tests/test_public.py   protected baseline regression suite
```

## Run

```bash
python -m pytest -q          # public baseline suite (39 tests)
python -m ruff check sluice tests
```

## Feature

The starter implements the non-transactional baseline only:
`Broker.create_producer`, `Broker.last_stable_offset` and `read_committed`
fetches are stubs.  Implement idempotent producers, transactions, staged
consumer-offset commits, `read_committed` isolation / last stable offset,
timeouts and epoch fencing exactly as specified in `docs/SPEC.md` §3–§4.  Add
your own black-box tests in `tests/test_transactions.py`; read `docs/SPEC.md` §6
for the modification-scope and code-quality rules before you start.
