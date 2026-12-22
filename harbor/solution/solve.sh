#!/bin/bash
# Reference solution entrypoint (Harbor oracle agent).
# Harbor copies solution/ to /solution and runs this script in the task workdir.
set -euo pipefail

SOLUTION_DIR="${SOLUTION_DIR:-/solution}"
APP_DIR="${APP_DIR:-/app}"

cp -r "$SOLUTION_DIR/sluice/." "$APP_DIR/sluice/"
cp "$SOLUTION_DIR/tests/test_transactions.py" "$APP_DIR/tests/test_transactions.py"

echo "Sluice reference solution applied to $APP_DIR"
