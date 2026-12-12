# FraudShield

Checkpoint 1 provides a local Docker Compose environment for synthetic UPI fraud detection. The FastAPI health endpoint and React infrastructure page report live dependency status.

## Start on Windows

Open PowerShell in `D:\FraudShield`. Docker Desktop must be running in Linux container mode. For a per-user installation whose CLI is outside the current PATH, use the first line below.

```powershell
$env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
$env:COMPOSE_PARALLEL_LIMIT = "1"
docker compose up -d --build --wait --wait-timeout 240
```

Open [the infrastructure page](http://127.0.0.1:5173/) or [the health endpoint](http://127.0.0.1:8000/health). Kafka and Redis use the private Compose network. Copy `.env.example` to `.env` to override development settings.

## Verify

With Docker on PATH, run `bash scripts/checkpoint1.sh` in a Linux shell or Git Bash. From PowerShell with Git for Windows installed, run the following.

```powershell
& "$env:ProgramFiles\Git\bin\bash.exe" scripts/checkpoint1.sh
```

The script builds images serially, starts the three combined KRaft brokers, Redis, API and frontend, verifies topic metadata, then runs each on-demand job individually. The reference, simulator and ML commands exercise dependencies and connectivity for later application code. Spark runs a real Kafka Structured Streaming query and a separate batch Parquet round trip. Probe records use the dedicated one-hour-retention `infra_probe` topic. Redis probes expire automatically.

Each broker has its own persistent data volume. Redis uses an append-only file with per-second fsync. The jobs share the project’s `data/` directory at `/workspace/data`. ML also mounts `ml/models/` at `/workspace/ml/models`. Spark has separate Docker volumes for its local Parquet probe and checkpoints. Use `docker compose stop` to release runtime memory and `docker compose up -d --wait` to resume the stack. Use `docker compose logs --tail 60 SERVICE` to inspect a service.

## Resource presets

The default starts at a configured 10 events/sec. Kafka uses three partitions per application topic, three replicas and a minimum ISR of two. The shared Python producer and Spark write probe request all acknowledgements and enable idempotence. Large runtimes use the Compose `jobs` profile and can be invoked individually, for example `docker compose run --rm spark-batch`.

On a larger machine use `docker compose --env-file infra/benchmark.env --profile jobs config` to inspect the full configuration. Use the same env file for startup and job commands. It sizes the broker heaps, Spark and ML for larger workloads and configures a 5,000 events/sec target. Measured throughput awaits the simulator and benchmark checkpoints.

See [implementation status](IMPLEMENTATION_STATUS.md) for executed checks and remaining work.
