#!/usr/bin/env bash
# Run from Git Bash or a Linux shell with Docker Compose access.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PARALLEL_LIMIT=1
compose=(docker compose)
"${compose[@]}" --profile jobs config -q
"${compose[@]}" --env-file infra/benchmark.env --profile jobs config -q

# Build once per distinct image. Serial builds fit the development VM.
for service in topic-init api frontend reference spark-batch ml-training; do
    "${compose[@]}" build "$service"
done
"${compose[@]}" up -d --no-build --wait --wait-timeout 240
"${compose[@]}" logs --no-color --tail=12 topic-init
# Re-run with populated volumes to check the idempotent path and current quorum.
"${compose[@]}" run --rm --no-deps -T topic-init
for service in reference simulator ml-training; do
    role="$service"
    [[ "$role" != ml-training ]] || role=ml
    "${compose[@]}" run --rm --no-deps -T "$service" python -m infra.probe "$role"
done
for role in streaming batch; do
    "${compose[@]}" run --rm --no-deps -T "spark-$role" --master 'local[1]' --driver-memory 480m --conf spark.ui.enabled=false /opt/fraudshield/spark_probe.py "$role"
done
"${compose[@]}" exec -T api python - <<'PY'
import json
from urllib.request import urlopen

with urlopen("http://frontend/", timeout=10) as response:
    assert b'<main id="root">' in response.read(), "React application root missing"
with urlopen("http://frontend/api/health", timeout=10) as response:
    result = json.load(response)
assert result == {"status": "ready", "brokers": 3, "topics": 4, "redis": True}, result
print("PASS frontend to API to Kafka and Redis", result)
PY
"${compose[@]}" ps -a
echo "PASS Checkpoint 1 infrastructure"
