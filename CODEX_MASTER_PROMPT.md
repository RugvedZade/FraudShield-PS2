# FRAUDSHIELD (PS2) — MASTER PROJECT SPECIFICATION

## 1. Mission

Build an end-to-end, production-oriented, real-time UPI fraud detection platform using Big Data Engineering, Machine Learning, Graph Analytics and Full-Stack Development.

Detect suspicious transactions before simulated payment approval using customer behaviour, transaction history, device activity, geographical patterns and account relationships.

Implement everything inside the existing project workspace.

## 2. Technology Stack

- Python
- Apache Kafka
- Apache Spark Structured Streaming
- Redis
- PySpark
- Apache Parquet
- XGBoost
- SHAP
- Pandas and NumPy
- Faker
- Uber H3
- NetworkX
- FastAPI
- WebSockets
- React with Vite
- Docker Compose
- Git
- Pytest

Select compatible, pinned dependency versions and verify compatibility.

## 3. Data Sources

References:
- https://h3geo.org/
- https://www.kaggle.com/datasets/ealaxi/paysim1
- https://faker.readthedocs.io/en/master/

Use Faker to generate synthetic Indian customer profiles and merchant information.

Use H3 for geographical indexing.

Use PaySim-inspired transaction patterns and support optional ingestion of the actual PaySim dataset. Document any transformations and distinguish synthetic UPI data from original PaySim records.

Never use actual customer financial information.

## 4. Checkpoint 1 — Infrastructure

Implement docker-compose.yml with:

- Three Kafka brokers using KRaft.
- Redis with persistence.
- Spark streaming environment.
- PySpark batch environment.
- Reference data generation service.
- Simulator service.
- ML training service.
- FastAPI backend.
- React frontend.

Configure Kafka with:
- Replication factor: 3.
- Minimum in-sync replicas: 2.
- Producer acknowledgements: all.
- Idempotent producers.
- At least 3 partitions per required topic.

Kafka topics:
- upi_txn
- app_event
- scored_txn
- dead_letter

Implement health checks, persistent volumes, service dependencies, automatic recovery and resource configurations.

Provide a lightweight development profile suitable for limited RAM while retaining a full benchmark configuration.

Verify actual service connectivity.

## 5. Checkpoint 2 — Reference Data and Simulator

Generate:

### customer_kyc.parquet
- user_id
- payer_vpa
- age_band
- home_city
- account_age_days
- kyc_verified

### merchants.parquet
- payee_vpa
- merchant_category
- risk_tier

### historical_txns_90d.parquet
Generate 90 days of labeled historical transactions for model training and behavioural baselines.

### Transaction stream: upi_txn

Fields:
- txn_id
- payer_vpa
- payee_vpa
- amount
- device_id
- ip_city
- lat
- lon
- channel: app, QR or collect
- timestamp
- is_fraud_label

Use payer_vpa as the Kafka message key.

### Application stream: app_event

Fields:
- event_id
- user_id
- payer_vpa
- event
- device_id
- timestamp

Event types:
- login
- OTP_fail
- SIM_change
- new_device
- password_reset

Use user_id as the Kafka message key.

### Simulator requirements

- Configurable event rate.
- Default development rate: 10 events/sec.
- Support workload targets from 1,000 to 5,000 events/sec.
- Realistic transaction amounts and customer behaviour.
- Approximately 1–2% baseline fraud.
- Approximately 1% duplicate events.
- Out-of-order events with 1–5 seconds of jitter.
- H3 geographical indexing.
- Producer delivery acknowledgement tracking.
- Deterministic test mode with configurable random seed.

Implement POST /simulate/mule-ring.

This endpoint must generate a live synthetic scenario involving one compromised account transferring money to 15 new payees within two minutes.

All events must pass through the actual Kafka and streaming pipeline.

## 6. Checkpoint 3 — Stream Processing

Implement Spark Structured Streaming to:

- Consume both Kafka topics.
- Parse and validate schemas.
- Handle event-time watermarks.
- Deduplicate txn_id and event_id.
- Route malformed records to dead-letter storage.
- Write raw events to Bronze Parquet.
- Maintain checkpoint recovery.
- Handle retries without duplicating logical decisions.

Generate rolling behavioural features:

- Transaction count in last 5 minutes.
- Transaction amount in last 5 minutes.
- Transaction count in last 1 hour.
- Transaction amount in last 1 hour.
- New payee indicator.
- New device indicator.
- Distance from previous transaction.
- Travel speed.
- H3 cell distance where applicable.
- Recent SIM changes.
- OTP failure count.
- Recent password resets.
- Risky application events in last 24 hours.
- Account age.
- Merchant risk tier.
- Historical transaction velocity.

Store live features, blocked devices and suspicious accounts in Redis.

Ensure features use only information available at scoring time. Handle out-of-order events, concurrent updates and retries safely. Document cross-topic ordering and late-event policies.

## 7. Checkpoint 4 — Machine Learning and Fraud Decisions

Implement ml/train.py.

Train an XGBoost classifier using historical synthetic data and optional transformed PaySim data.

Requirements:
- Consistent training and inference feature definitions.
- Time-based training, validation and test splits.
- Class imbalance handling.
- Prevent ground-truth label leakage.
- Confusion matrix.
- Precision.
- Recall.
- F1 score.
- ROC-AUC.
- PR-AUC.
- False-positive rate.
- Threshold selection using validation data.

Save versioned model artifacts under ml/models/v1/.

Implement inline model inference and SHAP or equivalent exact tree contribution explanations.

For each transaction, generate:
- txn_id
- fraud_score
- top_3_reasons
- decision
- model_version
- scoring_timestamp
- inference_latency_ms
- end_to_end_latency_ms

Decision types:
- APPROVE
- HOLD
- BLOCK

Combine ML probability thresholds with configurable hard rules.

Examples:
- Blocked device: BLOCK.
- Recent SIM change and amount above INR 25,000: HOLD or BLOCK.
- Suspicious transaction velocity and new payees: elevated risk.

Publish decisions to scored_txn.

Preserve ground-truth labels separately for evaluation only.

Target p95 AI scoring latency below 500 ms, including explanation generation. Measure it rather than assuming it.

## 8. Checkpoint 5 — Batch ETL and Graph Analytics

Build PySpark pipelines:

### Bronze
Raw transactions and application events.

### Silver
- Schema validation.
- Deduplication.
- Missing-value checks.
- Outlier detection.
- Data quality report.
- Cleaned transaction and decision records.

### Gold
- Daily transaction volume.
- Total transaction amount.
- Fraud rate.
- Fraud rate by city.
- Fraud rate by channel.
- Hourly fraud patterns.
- Approved, held and blocked transactions.
- Model precision, recall and F1.
- False-positive rate.
- Suspicious account summaries.

Compare HOLD/BLOCK predictions against ground-truth fraud labels. Document the treatment of held transactions.

Implement NetworkX directed graphs:
- payer_vpa to payee_vpa edges.
- High fan-out detection.
- High fan-in detection.
- Suspicious account clusters.
- Mule-ring indicators.

Use configurable time windows and graph size limits.

Write suspicious account identifiers back to Redis.

## 9. Checkpoint 6 — FastAPI Backend

Implement:
- GET /health
- GET /metrics
- GET /alerts
- GET /transactions
- GET /network
- POST /payment
- POST /simulate/mule-ring
- POST /feedback
- WebSocket /ws/live

Requirements:
- Actual Kafka and Redis integration.
- Live event broadcasting.
- Request validation.
- Error handling.
- Structured logging.
- WebSocket reconnect support.
- Bounded queues and backpressure handling.
- Initial state snapshot followed by live updates.
- API documentation.
- Safe local-only defaults.

No hard-coded responses.

## 10. Checkpoint 7 — React Live Dashboard

Build a professional, responsive fintech dashboard with a dark navy theme, readable typography and meaningful risk colours.

### Customer Payment Screen
- Enter synthetic payment details.
- Submit test payment.
- Display APPROVED, HELD or BLOCKED.
- Display fraud score and reasons.
- Show transaction decision latency.

### Analyst Console
- Live transaction feed.
- Live fraud alerts.
- Fraud score.
- Top three reason codes.
- Transaction filters.
- Alert search.
- Suspicious accounts.
- Transaction detail panel.

### Network Graph
- Interactive payer-to-payee graph.
- Highlight suspicious accounts and edges.
- Live mule-ring visualization.
- Zoom and pan.
- Clickable account nodes.
- Bounded graph size.

### Live Telemetry
- Actual events per second.
- Actual Kafka consumer lag.
- End-to-end p95 latency.
- AI scoring p95 latency.
- Total transactions.
- Approvals.
- Holds.
- Blocks.
- Fraud detection metrics when sufficient labels are available.

Use WebSockets for live updates. No polling or manual refresh.

Display loading, empty, disconnected and error states correctly.

Never fabricate dashboard values.

## 11. Checkpoint 8 — Analyst Feedback

Implement analyst actions:
- Confirm Fraud.
- False Alarm.

Persist feedback under data/feedback/labels.parquet using a safe append strategy.

Provide a retraining workflow combining historical data with validated analyst labels.

Version every new model and evaluate it before deployment.

Do not automatically replace the active model with an unevaluated model.

## 12. Checkpoint 9 — Testing and Reliability

Implement executable scripts:

### scripts/checkpoint1.sh
Verify Kafka, Redis, reference data and simulator connectivity.

### scripts/benchmark_5k.sh
Run 5,000 events/sec for 10 minutes on suitable hardware.

Measure:
- Requested and achieved throughput.
- Producer acknowledgement count.
- Kafka consumer lag.
- End-to-end p95 latency.
- AI scoring p95 latency.
- Processing errors.

Targets:
- End-to-end p95 below 3,000 ms.
- AI scoring p95 below 500 ms.

Print actual pass/fail results.

### scripts/chaos_test.sh
- Run a controlled workload.
- Stop one Kafka broker.
- Verify continued ingestion.
- Verify automatic failover.
- Restart the broker.
- Wait for processing to catch up within a bounded timeout.
- Reconcile acknowledged unique event IDs against Bronze records and scored transaction IDs separately.
- Account for duplicates, rejected events and declared late-event policies.
- Report missing events explicitly.

Do not claim zero data loss without successful reconciliation.

Implement unit tests, integration tests and end-to-end smoke tests.

Run smaller tests on the development laptop. Document full benchmark requirements separately.

## 13. Documentation

Complete:
- README.md
- AGENTS.md
- IMPLEMENTATION_STATUS.md
- docs/architecture.md
- docs/data_dictionary.md
- docs/troubleshooting.md
- docs/api_documentation.md
- docs/viva_preparation.md
- .env.example
- .gitignore

Include a Mermaid architecture diagram, setup commands, test commands, model details, limitations, data lineage and troubleshooting instructions.

Document ownership across six engineers:
1. Platform Engineer / Lead
2. Streaming Data Engineer
3. Batch Data Engineer
4. ML Engineer
5. Full-Stack Developer
6. QA and Reliability Engineer

## 14. Execution Strategy

Work in checkpoint order.

For every checkpoint:
1. Inspect existing files.
2. Implement actual code.
3. Validate configuration and dependencies.
4. Execute the relevant services and tests.
5. Inspect real logs and outputs.
6. Fix errors.
7. Record actual verification evidence.
8. Update IMPLEMENTATION_STATUS.md.
9. Create a Git checkpoint.

Do not stop after generating an implementation plan.

Continue automatically through all feasible checkpoints.

Start at a low event rate and inspect available memory before starting heavyweight services.

Keep the project in D:\FraudShield. When using Ubuntu, access it through /mnt/d/FraudShield.

Do not create another project copy.

## 15. Final Acceptance Criteria

The project is complete only when:
- Docker services start successfully.
- Reference data is generated.
- Kafka receives actual live events.
- Spark processes both streams.
- Redis stores real behavioural features.
- XGBoost generates actual fraud scores.
- Every transaction receives a traceable decision.
- Bronze, Silver and Gold pipelines work.
- FastAPI broadcasts real data.
- React displays live transactions.
- The mule-ring scenario appears on the network graph.
- Analyst feedback persists.
- Tests produce documented results.
- The repository is ready for GitHub.

Distinguish implemented, verified, failed and untested requirements.

Never fabricate benchmark results, accuracy metrics or implementation status.

BEGIN IMPLEMENTATION.