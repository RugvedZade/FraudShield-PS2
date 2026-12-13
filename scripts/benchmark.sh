#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
rate=${1:-10}
seconds=${2:-60}
run="load-$(date +%s)-$RANDOM"
compose=(docker compose)
if [[ -n "${FRAUDSHIELD_ENV_FILE:-}" ]]; then compose+=(--env-file "$FRAUDSHIELD_ENV_FILE"); fi
"${compose[@]}" up -d --wait api frontend
"${compose[@]}" up -d --no-deps spark-streaming
"${compose[@]}" run --rm --no-deps -T simulator python -m simulator.produce --rate "$rate" --count "$((rate * seconds))" --run-id "$run"
"${compose[@]}" exec -T api python -m scripts.reconcile "$run" --timeout "${RECONCILE_TIMEOUT:-300}" --require-targets
