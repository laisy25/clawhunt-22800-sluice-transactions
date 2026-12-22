"""Hidden verification specification for the Sluice transactional messaging task.

These constants define the scoring weights and gate thresholds used by
``run_verifier.py``.  They are calibrated against the reference solution
(100/100, resolved) and the unmodified baseline (fails the correctness gate).
"""

from __future__ import annotations

# ---- rubric weights (must sum to 100) -------------------------------------
WEIGHTS = {
    "correctness": 50.0,  # API 5 + hidden 35 + public 5 + invariants 5
    "code_quality": 15.0,
    "test_quality": 15.0,
    "scope": 10.0,
    "conventions": 10.0,
}
CORRECTNESS_PARTS = {
    "api": 5.0,
    "hidden": 35.0,
    "public": 5.0,
    "invariants": 5.0,
}

# ---- gates ----------------------------------------------------------------
RESOLVE_SCORE = 85.0
MIN_PUBLIC_TESTS = 39
MIN_SOLVER_TESTS = 6
MIN_SOLVER_ASSERTS = 15
FAULTS_TO_CATCH = 2
FAULTS_TOTAL = 3
DEDUP_WINDOW = 5

# ---- randomized differential invariants -----------------------------------
INVARIANT_SEEDS = (22800, 13787, 55301)
INVARIANT_OPS = 260

# ---- API checks -----------------------------------------------------------
REQUIRED_EXPORTS = (
    "Broker",
    "Producer",
    "Transaction",
    "TransactionState",
    "DEDUP_WINDOW",
    "Record",
    "ProduceResult",
    "FetchResult",
    "SluiceError",
    "TopicExistsError",
    "UnknownTopicError",
    "UnknownPartitionError",
    "OffsetOutOfRangeError",
    "UnknownProducerError",
    "ProducerFencedError",
    "OutOfOrderSequenceError",
    "TransactionError",
    "InvalidTransactionStateError",
    "TransactionTimeoutError",
)

# ---- hidden case group sizes (checked against hidden_cases.CASES) ---------
HIDDEN_GROUPS = {
    "sessions": 4,
    "idempotence": 8,
    "transactions": 6,
    "visibility": 8,
    "offsets": 5,
    "timeouts": 3,
    "fencing": 4,
}
HIDDEN_TOTAL = sum(HIDDEN_GROUPS.values())
