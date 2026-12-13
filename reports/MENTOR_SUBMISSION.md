# FraudShield mentor submission

## Implementation priorities

1. Generate reproducible synthetic reference data and obtain broker delivery receipts for both input topics.
2. Persist raw Kafka records with restartable Spark checkpoints and derive event-time features.
3. Fit and evaluate a versioned model, publish decisions and reconcile them to inputs.
4. Run Silver, Gold and graph analysis, then connect customer and analyst views.
5. Exercise feedback, failure recovery and benchmark tooling. Record measured results and outstanding acceptance criteria.
