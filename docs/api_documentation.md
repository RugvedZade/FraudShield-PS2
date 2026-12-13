# Local API

The FastAPI schema is available at [Swagger UI](http://127.0.0.1:8000/docs). The frontend uses the same-origin `/api/` proxy.

| Method and path | Result |
|---|---|
| GET `/health` | Live three-broker, topic and Redis readiness |
| GET `/catalog` | Synthetic payers, merchants and cities |
| GET `/metrics` | Kafka lag, throughput, rolling latency percentiles, decisions and labeled detection metrics |
| GET `/transactions`, `/alerts` | Up to 150 recent decisions or HOLD/BLOCK alerts |
| GET `/transactions/{id}` | Stored decision, or 404 for a pending or unknown ID |
| GET `/network` | Bounded graph, directed edges, high-degree accounts and clusters |
| POST `/payment` | Validate a synthetic payment and await broker acknowledgement. Returns HTTP 202 with transaction ID |
| POST `/simulate/mule-ring` | Acknowledged transfers from one compromised account to 15 unique synthetic payees |
| POST `/feedback` | Persist a confirm-fraud or false-alarm review and return its ID |
| WS `/ws/live` | Initial snapshot, latest updates and idle telemetry. Optional `txn_id` watches a particular pending payment |

Example payment body:

```json
{"payer_vpa":"u0001@synthetic","payee_vpa":"m0001@synthetic","amount":450.75,"channel":"app","request_id":"demo-request-01"}
```

Reusing the same request ID and details preserves the transaction ID. Conflicting request details return 409. A pending response carries no payment approval. The WebSocket delivers the scored decision. Feedback accepts a `txn_id` and an `action` of `confirm_fraud` or `false_alarm`.

Each connection keeps a single pending snapshot. A slow client receives the latest state and can fetch individual transactions by ID. The browser reconnects with bounded exponential backoff. Spark's internal sink, export and graph routes require a local service token and are blocked by the frontend proxy.
