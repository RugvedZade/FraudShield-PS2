#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export FRAUDSHIELD_ENV_FILE=infra/benchmark.env
export RECONCILE_TIMEOUT=${RECONCILE_TIMEOUT:-1800}
exec bash scripts/benchmark.sh 5000 600
