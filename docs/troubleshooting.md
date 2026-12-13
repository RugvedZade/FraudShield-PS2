# Troubleshooting

- **Docker CLI missing in PowerShell.** Add the per-user Docker Desktop `resources\bin` directory to the session PATH and verify `docker version` returns a Linux server.
- **Kafka startup.** Inspect `docker compose logs --tail 100 kafka-1 topic-init`. The development log-cleaner buffer and heap sizes were tested together. Preserve the cluster ID and Kafka volumes on restart.
- **Payment stays pending.** Check the broker receipt, `docker compose ps -a spark-streaming api` and `docker compose logs --tail 60 spark-streaming api`. Start Spark with `docker compose up -d spark-streaming`. Its checkpoint lives on the named volume. Failed requests retry on process restart.
- **Model or reference files missing.** Run reference generation and the versioned training command from the README. Existing reference files and model versions are protected from replacement.
- **Source lag or high latency.** Compare the run reconciliation with Spark batch times. Startup backlog, Parquet I/O and memory contention contribute to end-to-end latency. Run batch ETL and training separately from the live JVM on this laptop.
- **Disconnected dashboard.** Verify the frontend proxy and `/api/health`. The live connection is `/api/ws/live`. A browser tab can reconnect and receive a fresh snapshot.
- **Failure evidence.** Inspect a run's `data/runs/<run>/deliveries.jsonl` and `reconciliation.json`. Use the Spark checkpoint, volumes, outbox and raw offsets when investigating. Avoid deleting them during recovery.
- **Reference generator interrupted.** Inspect `data/reference/.generating` and each target Parquet file. The lock protects against concurrent writers. Resolve an incomplete set explicitly before generating a replacement.
