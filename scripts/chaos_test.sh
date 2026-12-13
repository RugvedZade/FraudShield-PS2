#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
run="chaos-$(date +%s)-$RANDOM"
restore() { docker compose start kafka-3 >/dev/null; }
trap restore EXIT
docker compose up -d --no-deps spark-streaming
docker compose run --rm --no-deps -T simulator python -m simulator.produce --rate 10 --count 400 --run-id "$run" &
pid=$!
# Begin after this run's producer has acknowledged input, including on a cold image.
for ((i=0; i<120; i++)); do
    [[ -s "data/runs/$run/deliveries.jsonl" ]] && break
    sleep 1
done
test -s "data/runs/$run/deliveries.jsonl"
docker compose stop -t 12 kafka-3
before=$(wc -l < "data/runs/$run/deliveries.jsonl")
sleep 6
after=$(wc -l < "data/runs/$run/deliveries.jsonl")
echo "Delivery records while broker 3 stopped: $before -> $after"
restore
wait "$pid"
docker compose run --rm --no-deps -T topic-init
docker compose exec -T api python -m scripts.reconcile "$run" --timeout 300
test "$after" -gt "$before"
trap - EXIT
echo "PASS broker recovery and run reconciliation"
