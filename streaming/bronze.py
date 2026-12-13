"""Atomic Parquet sink for a bounded Spark microbatch. The offset set identifies retries."""
import hashlib
import json
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA = pa.schema([("topic",pa.string()),("partition",pa.int32()),("offset",pa.int64()),
                    ("key",pa.string()),("raw",pa.string()),("received",pa.int64()),("event_ms",pa.int64())])


def persist(root,rows):
    coords = sorted((r["topic"],r["partition"],r["offset"]) for r in rows)
    digest = hashlib.sha256(json.dumps(coords).encode()).hexdigest()[:24]
    target = root/("batch-"+digest)
    root.mkdir(parents=True,exist_ok=True)
    if not target.is_dir():
        with tempfile.TemporaryDirectory(dir=root,prefix=".stage-") as tmp:
            staging = Path(tmp)/"records"
            staging.mkdir()
            pq.write_table(pa.Table.from_pylist(rows,schema=SCHEMA),staging/"part-00000.parquet")
            staging.rename(target)
    return target.name
