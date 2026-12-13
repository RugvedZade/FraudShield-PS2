# FraudShield Implementation Status

| Checkpoint | Module | Status |
|---|---|---|
| 0 | Project structure | Completed |
| 1 | Infrastructure | Completed and verified on the development engine |
| 2 | Reference data and simulator | Parquet and both Kafka inputs verified. Mule-ring endpoint integration in progress. |
| 3 | Stream processing | Both Kafka topics, Bronze, Redis and logical reconciliation verified. Recovery and edge tests in progress. |
| 4 | Machine learning | v1 trained and evaluated, live Kafka scores and exact tree contributions verified. |
| 5 | Batch ETL and graph analytics | Pending |
| 6 | FastAPI backend | Pending |
| 7 | React live dashboard | Pending |
| 8 | Analyst feedback | Pending |
| 9 | Testing and reliability | Pending |
| 10 | Documentation and GitHub | Pending |

## Checkpoint 1 verification — 12 December 2026

All commands ran against the project at `D:\FraudShield`. Git started on a clean `main` at `3cbb5f2`.

| Check | Observed result |
|---|---|
| Windows host | Windows 11 Home Single Language, Intel i5-1135G7, 8 logical processors. Windows reported 8,123,000 KiB usable RAM and 704,244 KiB free at inspection. |
| Development tools | Git 2.55.0.windows.5. Ubuntu 26.04.1 LTS running on WSL 2, with the workspace available at `/mnt/d/FraudShield`. |
| Docker | Desktop 4.101.0, Linux Engine 29.10.1, Compose v5.8.1. Engine reported 8 CPUs and 2,058,289,152 bytes of RAM. Used the per-user Windows Docker CLI and Git Bash. |
| Compose | Development and benchmark configurations passed `docker compose --profile jobs config -q`, using `--env-file infra/benchmark.env` for the latter. |
| Kafka | All three KRaft brokers became healthy. The initializer queried Kafka and verified 3 partitions, replication factor 3, 3 in-sync replicas per partition and minimum ISR 2 for each of `upi_txn`, `app_event`, `scored_txn`, `dead_letter` and the isolated `infra_probe` topic. |
| Simulator connectivity | The idempotent producer received an acknowledgement with `acks=all`. A consumer assigned to the acknowledged partition and offset read back the exact key and value (first probe, partition 2, offset 0). Configured development rate was 10 events/sec. |
| Redis persistence | Wrote a unique expiring marker, restarted Redis, waited for health, and matched the retrieved value. Redis logs confirmed loading the base and incremental append-only files. |
| HTTP | Both Windows loopback requests, direct to port 8000 and through the frontend on port 5173, returned HTTP 200 with `{"status":"ready","brokers":3,"topics":4,"redis":true}`. |
| React build | Vite built the production bundle. The module referenced by the served HTML returned HTTP 200 from Windows (187,285 bytes). |
| Restart and repeat initialization | The core stack restarted against its existing volumes. Re-running `topic-init` exited successfully with all replicas in sync. The next simulator probe read back partition 2, offset 1. |
| Reference runtime | The reference job reached all three brokers and Redis, completed an expiring Redis write/read, and exercised Faker, H3 and PyArrow 19.0.1. |
| Spark streaming | Spark 3.5.5 wrote a unique Kafka marker with all acknowledgements. A Structured Streaming query used the Kafka connector and a fresh checkpoint directory to consume the topic, and matched exactly one copy of that marker. |
| PySpark batch | The separate local Spark job wrote three rows to Parquet in the data volume and read back the exact values 0, 1 and 2. |
| ML runtime | The CPU image passed `pip check`. The training-service probe reached Kafka and Redis and successfully imported XGBoost 3.0.2, SHAP 0.47.2, Pandas 2.2.3, NetworkX 3.4.2 and PyArrow 19.0.1. |
| Overall | `bash scripts/checkpoint1.sh` exited 0 and printed `PASS Checkpoint 1 infrastructure`. Final Compose status showed all six long-running containers healthy and the topic initializer exited 0. The jobs ran sequentially and exited successfully. |

The local run transcript is in `logs/checkpoint1-run.log` (excluded from Git). The repeatable check is [scripts/checkpoint1.sh](scripts/checkpoint1.sh), with startup and resource settings in [README.md](README.md).

### Issues resolved

- Docker was outside the active Windows PATH. The installed CLI under `%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin` connected to the existing `desktop-linux` engine.
- Initial Kafka startup failed with `OutOfMemoryError` in `LogCleaner`. Setting the development deduplication buffer to 8 MiB allowed all brokers to start with 176 MiB maximum heaps. The benchmark preset uses a 128 MiB cleaner buffer and larger heaps.
- The first Redis read immediately after restart received a connection refusal. Waiting for the service health check before reading produced a successful persistence test.

### Scope

The reference, simulator and training services currently run infrastructure probes. Domain data generation and continuous load start in Checkpoint 2. Streaming business logic, model training, analyst endpoints and dashboard features belong to later checkpoints. The benchmark preset has only been configuration-validated.

## Known Constraints
- Windows with Ubuntu WSL 2.
- Limited development RAM.
- Full performance benchmark requires hardware validation.

## Instructions
Update this document after every implementation checkpoint with actual test results, completed tasks, errors, limitations and remaining work.

## 13 December delivery run

Generated 120 synthetic customers, 65 merchants and 9,000 labeled transactions across 90 days. Kafka acknowledged 101 transaction and 19 app messages at a configured 10 events/sec (9.74 acknowledged/sec). Delivery coordinates are under reports/proof/kafka.

The first run reconciled 120 raw offsets and 101 scored IDs. Source backlog accumulated during implementation. AI p95 was 5.04 ms and end-to-end p95 was 424,548 ms in this catch-up run. Held-out model F1 was 0.800, precision 0.750 and recall 0.857. See reports/proof/checkpoint3/first-run.json and reports/proof/ai_model/evaluation.json.
