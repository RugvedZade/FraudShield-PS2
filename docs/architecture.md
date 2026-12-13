# Architecture

```mermaid
flowchart LR
  Ref[Synthetic reference Parquet] --> Sim[Simulator]
  Ref --> Train[XGBoost training]
  Train --> Model[Versioned CPU model]
  Sim --> K[Kafka KRaft cluster]
  UI[Customer and analyst React views] --> API[FastAPI]
  API -->|payment and mule inputs| K
  K -->|upi_txn and app_event| S[Spark Structured Streaming]
  S -->|bounded microbatches| Sink[Authenticated scoring and storage sink]
  Model --> Sink
  Ref --> Sink
  Sink --> Bronze[Bronze Parquet]
  Sink --> DB[SQLite WAL ledger and outbox]
  DB -->|acknowledged delivery| K
  Sink --> Redis[Redis hot features]
  DB --> API
  API -->|WebSocket snapshots| UI
  Bronze --> Batch[PySpark Silver and Gold]
  DB -->|consistent snapshot| Batch
  Batch --> Graph[NetworkX graph]
  Graph --> Redis
  UI -->|analyst review| Feedback[Feedback Parquet]
  Feedback --> Train
```

The three brokers replicate each input and decision topic. Acknowledged simulator deliveries include Kafka partition and offset. The payment API returns a receipt and a pending status. A scored transaction supplies the final simulated payment disposition.

## Streaming and recovery

Spark reads both topics in one query, parses a typed schema, attaches Kafka coordinates and applies a two-minute event-time watermark. The bounded microbatch sink sorts by event time, with app events first on equal timestamps and partition/offset as tie-breakers. A later microbatch can contain earlier event times. Features include only observations already received with timestamps at or before the transaction. Previously published decisions stay immutable.

The sink compares events with the previous committed maximum event time minus two minutes. Invalid timestamps and malformed records cannot advance the maximum. The sink records duplicates separately. Events beyond the allowed lateness go to `dead_letter` with their original coordinates and reason. This explicit cutoff also works with Spark's `foreachBatch` output, where a watermark alone does not reject arbitrary input rows.

The local sink writes immutable Bronze Parquet using a directory named by the input offset set. On the laptop, Spark sends its collected batch to the FastAPI process, which writes Parquet with PyArrow and runs the CPU model. One local writer serializes feature updates. SQLite WAL on a Docker volume holds point-in-time observations, unique decisions, processed input offsets and an outbox. Redis stores expiring feature snapshots and blocked-device and suspicious-account state. This deployment uses a single API worker.

Each microbatch completes after the sink persists Bronze, commits decisions, delivers the Kafka outbox and updates Redis. On retry, the same offset set reuses its Bronze directory and each processed offset is recognized. Event IDs deduplicate across offsets within each input topic. The decision key is the transaction ID. A failure between broker acknowledgement and outbox commit can repeat the same keyed Kafka publication. Consumers should deduplicate by transaction ID. The reconciliation script counts duplicate physical publications separately from unique decisions.

## Batch and review

The batch driver requests a consistent SQLite read snapshot, matches it to immutable Bronze offsets and publishes versioned Silver and Gold directories. A manifest appears after validation. Gold counts HOLD and BLOCK as predicted positives, and excludes transactions without evaluation labels from classification metrics. The graph ranks accounts by distinct directed counterparties within a configurable time window. High-degree merchants can also be flagged.

Feedback writes one Parquet file per review with the original frozen features. Retraining can combine reviewed examples with historical and labeled live records, using label availability times. Deploying a candidate requires explicitly selecting its version.

## Engineering ownership

| Role | Scope |
|---|---|
| Platform engineer / lead | Compose, storage, broker quorum, resource presets |
| Streaming data engineer | Kafka inputs, event time, state, Bronze and recovery |
| Batch data engineer | Silver, Gold, quality reports and graph analytics |
| ML engineer | Feature contract, time splits, XGBoost, thresholds and explanations |
| Full-stack developer | API, payments, live dashboard and feedback |
| QA and reliability engineer | Integration tests, broker recovery, reconciliation and proof |

These are project responsibilities. This implementation was built in the shared workspace without importing teammates’ source code.
