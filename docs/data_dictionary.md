# Data dictionary and lineage

All customer, merchant, device and payment identities are synthetic. Amounts in the UPI simulator are INR. Event and scoring timestamps use UTC epoch milliseconds. The dashboard displays local time.

| Dataset | Key | Contents and lineage |
|---|---|---|
| `data/reference/customer_kyc.parquet` | `payer_vpa`, `user_id` | Seeded Indian Faker identities, age bands, home cities, KYC flags and account age at the reference date |
| `data/reference/merchants.parquet` | `payee_vpa` | Synthetic merchant names, categories and low/medium/high risk tiers |
| `data/reference/historical_txns_90d.parquet` | `txn_id` | Ninety days of generated transactions with amounts, devices, city coordinates, H3 cell, channel and simulation labels |
| `upi_txn` | Kafka key `payer_vpa` | Unique transaction ID, payer, payee, device, amount, channel, city, coordinates, timestamp and optional synthetic evaluation label |
| `app_event` | Kafka key `user_id` | Event ID, payer, user, device, timestamp and login, OTP failure, SIM change, new device or password reset |
| Bronze | topic, partition, offset | Raw JSON, string key, broker message timestamp and parsed event time. Includes malformed records and repeated logical IDs |
| Redis `fs:features:<payer>` | payer VPA | Latest event-time transaction feature vector, timestamp and transaction ID |
| `scored_txn` | Kafka key `txn_id` | Probability, decision, model version, scoring timestamp, latency, highest absolute tree contributions and payment context |
| `dead_letter` | topic/partition/offset | Original input and rejection reason |
| Silver | transaction or event ID | Deduplicated accepted inputs, cleaned payment records and model decisions |
| Gold | day, hour, city, channel or decision | Counts, amount, labeled fraud rate, quality metrics and account graph |
| `data/feedback/labels.parquet/` | feedback UUID | Analyst action, binary label, transaction ID, event time, review time and frozen feature JSON |

## Features

Training and serving call the same feature function. Transaction count and amount cover trailing five-minute and one-hour windows. Novel devices, new payees and average daily velocity look back 90 days. Geography uses the preceding known transaction, haversine distance, elapsed time, speed and H3 grid distance. A grid distance of -1 indicates unavailable traversal. App-event counts use 24 hours. Age, merchant tier, city mismatch and KYC come from reference data. Labels never enter the feature list.

## Optional PaySim input

Pass a locally supplied **synthetic PaySim** CSV to training with `--paysim /workspace/data/imports/paysim.csv`. The default cap is 10,000 retained rows. `--paysim-limit` controls that limit. TRANSFER and CASH_OUT rows retain their numeric amounts and original `isFraud` labels. Hourly `step` is anchored to the beginning of the synthetic history. Stable hashes map origin/destination identifiers into the synthetic catalog. Channel, city, device and H3 location are generated proxies. PaySim amounts have no asserted INR exchange rate. Balances and `isFlaggedFraud` are excluded. The baseline model uses only generated UPI history.
