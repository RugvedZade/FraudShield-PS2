#!/usr/bin/env bash
set -eu
while true; do
    /opt/spark/bin/spark-submit --master "local[${SPARK_CORES:-1}]" --driver-memory "${SPARK_HEAP:-480m}" \
      --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=3 /code/batch/job.py
    sleep "${BATCH_INTERVAL_SECONDS:-3600}"
done
