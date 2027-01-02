#!/usr/bin/env bash
# Run the daily batch jobs in order (PLAN.md, work of C). Stops at the first failure.
# Usage: ./orchestration/daily.sh [lake folder inside the container]
set -euo pipefail
cd "$(dirname "$0")/.."

LAKE="${1:-/workspace/data/lake}"
run() { MSYS_NO_PATHCONV=1 docker compose -f infra/docker-compose.yml run --rm --no-deps spark "$@"; }

# C: posts, reposts, training_examples
run python -m batch.daily_job --lake "$LAKE"

# D: accounts, then E: training and test. Add their commands here when they are merged.
