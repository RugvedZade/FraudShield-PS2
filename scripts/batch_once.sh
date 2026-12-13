#!/usr/bin/env bash
# Temporarily release the streaming JVM on a limited-memory engine.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -n "$(docker compose ps --status running -q spark-streaming)" ]]; then
    trap 'docker compose start spark-streaming' EXIT
    docker compose stop --timeout 30 spark-streaming
fi
docker compose run --rm -T spark-batch
