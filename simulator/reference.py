import json
import os
import random
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq
import pyarrow as pa
from faker import Faker

from simulator.events import CITIES, transaction

DATA = Path(os.environ.get("DATA_ROOT", "/workspace/data"))
REFERENCE = DATA / "reference"
DAY = 86400000


def rows(name):
    return pq.read_table(REFERENCE / (name + ".parquet")).to_pylist()


def generate():
    from collections import Counter
    names = ("customer_kyc", "merchants", "historical_txns_90d")
    REFERENCE.mkdir(parents=True, exist_ok=True)
    lock = REFERENCE / ".generating"
    lock.mkdir()
    try:
        if not all((REFERENCE / (n + ".parquet")).exists() for n in names):
            if any((REFERENCE / (n + ".parquet")).exists() for n in names):
                raise RuntimeError("Partial reference dataset exists; inspect it before generation")
            rng = random.Random(2026)
            fake = Faker("en_IN")
            fake.seed_instance(2026)
            users = [{"user_id": f"u{i:04}", "payer_vpa": f"u{i:04}@synthetic", "name": fake.name(),
                      "home_city": rng.choice(list(CITIES)), "age_band": rng.choice(["18–29", "30–49", "50+"]),
                      "account_age_days": rng.randint(100, 3600), "kyc_verified": rng.random() > 0.07}
                     for i in range(120)]
            merchants = [{"payee_vpa": f"m{i:04}@synthetic", "name": fake.company(),
                          "merchant_category": rng.choice(["groceries", "travel", "electronics", "dining"]),
                          "risk_tier": rng.choice(["low", "low", "medium", "high"])} for i in range(65)]
            start = (int(time.time() * 1000) // DAY - 90) * DAY
            history = [transaction(rng.choice(users), rng.choice(merchants), rng,
                                   start + i * DAY // 100, f"history-{i}") for i in range(9000)]
            with TemporaryDirectory(dir=REFERENCE) as tmp:
                for name, records in zip(names, [users, merchants, history]):
                    pq.write_table(pa.Table.from_pylist(records), Path(tmp) / (name + ".parquet"))
                for name in names:
                    (Path(tmp) / (name + ".parquet")).rename(REFERENCE / (name + ".parquet"))
        labels = rows(names[2])
        print(json.dumps({"rows": {n: pq.ParquetFile(REFERENCE / (n + ".parquet")).metadata.num_rows for n in names},
                          "days": len({r["timestamp"] // DAY for r in labels}),
                          "labels": Counter(r["is_fraud_label"] for r in labels),
                          "schemas": {n: str(pq.read_schema(REFERENCE / (n + ".parquet"))) for n in names}}, indent=2))
    finally:
        lock.rmdir()


if __name__ == "__main__":
    generate()
