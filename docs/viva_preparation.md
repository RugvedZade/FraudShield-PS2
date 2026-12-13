# Demonstrating FraudShield

1. Open the customer application and choose a synthetic payer and merchant. Submit a payment. Show its pending receipt, then its live decision and three signed model contributions.
2. Open the analyst console. Search the transaction ID, inspect its score and submit analyst feedback. Each review creates an immutable Parquet part.
3. Run the mule-ring demo. Filter by its scenario ID to see 15 transfers to new payees. Inspect the high fan-out account in the graph.
4. Open the mentor submission. Match a producer receipt to a Bronze partition/offset and inspect the Kafka decision reconciliation. Explain why repeated input records and logical decisions have different counts.
5. Show the chronological validation and test splits. The runtime uses XGBoost exact tree contributions on the raw margin scale; these signed values have different units from the final probability.
6. Compare AI inference latency to end-to-end latency. The latter includes Kafka waiting and stream scheduling. Read the measured development run and the benchmark status before discussing targets.
