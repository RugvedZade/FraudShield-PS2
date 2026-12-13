#!/usr/bin/env bash
# Start a complete local environment from the workspace. Existing references and model are reused.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PARALLEL_LIMIT=1
for service in topic-init reference api spark-streaming frontend; do
    docker compose build "$service"
done
docker compose up -d --no-build --wait --wait-timeout 240
docker compose run --rm --no-deps -T reference
if [[ ! -f ml/models/v1/model.ubj ]]; then
    docker compose run --rm --no-deps -T ml-training
fi
docker compose up -d --no-build spark-streaming
if [[ "${1:-}" != "--no-simulator" ]]; then
    docker compose up -d --no-build --no-deps simulator
fi
docker compose ps
