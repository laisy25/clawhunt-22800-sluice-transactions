#!/bin/bash
# SluiceMQ task verifier entrypoint (Harbor shared mode).
# Harbor uploads this tests/ directory to /tests and runs the script in the
# task environment with the agent workspace at /app; results land in
# /logs/verifier/rubric.json and /logs/verifier/reward.txt.
set -euo pipefail

TESTS_DIR="${TESTS_DIR:-/tests}"
APP_DIR="${APP_DIR:-/app}"
LOG_DIR="${VERIFIER_LOG_DIR:-/logs/verifier}"
mkdir -p "$LOG_DIR"

export PYTHONDONTWRITEBYTECODE=1
export PYTHONHASHSEED=0

set +e
python "$TESTS_DIR/verifier/run_verifier.py" \
  --submission "$APP_DIR" \
  --out "$LOG_DIR/rubric.json" \
  --reward-dir "$LOG_DIR"
status=$?
set -e

if [ "$status" -ne 0 ] || [ ! -f "$LOG_DIR/reward.txt" ]; then
  echo "verifier did not complete cleanly (status=$status); writing reward 0" >&2
  echo 0 > "$LOG_DIR/reward.txt"
fi

echo "reward: $(cat "$LOG_DIR/reward.txt")"
