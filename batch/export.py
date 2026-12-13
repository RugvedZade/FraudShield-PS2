"""Consistent, immutable input snapshot for the offline Spark aggregation."""
import json
import os
import time
from contextlib import closing
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from common.connections import redis_client
from streaming.store import DATA, connect


def snapshot():
    run = str(time.time_ns())+"-"+uuid4().hex[:8]
    path = DATA/"batch"/"inputs"/run
    path.mkdir(parents=True)
    with closing(connect()) as db:
        db.execute("BEGIN")
        specs = [
            ("records","SELECT topic,part AS partition,offset,id,status FROM records",
             pa.schema([("topic",pa.string()),("partition",pa.int32()),("offset",pa.int64()),("id",pa.string()),("status",pa.string())])),
            ("decisions","SELECT id AS txn_id,payload FROM decisions",
             pa.schema([("txn_id",pa.string()),("payload",pa.string())]))]
        for name,sql,schema in specs:
            with pq.ParquetWriter(path/(name+".parquet"),schema) as writer:
                cursor = db.execute(sql)
                while chunk := cursor.fetchmany(1024):
                    writer.write_table(pa.Table.from_pylist([dict(r) for r in chunk],schema=schema))
    return {"run":run}


def publish_graph(report):
    cache = redis_client()
    with cache.pipeline(transaction=True) as pipe:
        pipe.delete("fs:suspicious_accounts")
        if report["suspicious"]:
            pipe.sadd("fs:suspicious_accounts",*report["suspicious"])
            pipe.expire("fs:suspicious_accounts",86400)
        pipe.set("fs:batch_graph",json.dumps(report),ex=86400)
        pipe.execute()
    return {"suspicious":len(report["suspicious"])}
