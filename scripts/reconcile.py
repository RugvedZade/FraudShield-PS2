"""Compare broker receipts, Bronze payload IDs and scored Kafka IDs for one controlled run."""
import argparse
import json
import os
import sqlite3
import tempfile
import time
from contextlib import closing
from pathlib import Path
from uuid import uuid4

import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError, TopicPartition

from common.connections import kafka_config
from streaming.store import DATA, connect
from api.views import lag


def scan_scores(audit, timeout):
    client = Consumer({**kafka_config(),"group.id":"audit-"+uuid4().hex,"enable.auto.commit":False,
                       "enable.partition.eof":True,"auto.offset.reset":"earliest"})
    topic = "scored_txn"
    try:
        meta = client.list_topics(topic,timeout=6).topics[topic]
        if meta.error:
            raise RuntimeError(str(meta.error))
        ends = {}
        assignments = []
        for part in meta.partitions:
            lo,hi = client.get_watermark_offsets(TopicPartition(topic,part),timeout=5)
            if hi > lo:
                ends[part] = hi
                assignments.append(TopicPartition(topic,part,lo))
        if assignments:
            client.assign(assignments)
        deadline = time.monotonic()+timeout
        while ends:
            if time.monotonic()>deadline:
                raise TimeoutError(f"Reading scored Kafka partitions timed out: {ends}")
            for msg in client.consume(1000,timeout=1):
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        if msg.partition() in ends and msg.offset() >= ends[msg.partition()]:
                            ends.pop(msg.partition())
                        continue
                    raise RuntimeError(str(msg.error()))
                if msg.partition() not in ends:
                    continue
                d = json.loads(msg.value())
                if msg.key().decode() != d["txn_id"]:
                    raise RuntimeError("Decision key mismatch")
                audit.execute("UPDATE expected SET scored=scored+1, ai=?, e2e=? WHERE id=? AND topic='upi_txn'",
                              (d["inference_latency_ms"],d["end_to_end_latency_ms"],d["txn_id"]))
                if msg.offset()+1 >= ends[msg.partition()]:
                    ends.pop(msg.partition())
    finally:
        client.close()


def reconcile(run,timeout,latency_gate):
    directory = DATA/"runs"/run
    summary = json.loads((directory/"summary.json").read_text())
    with tempfile.TemporaryDirectory() as tmp, closing(sqlite3.connect(Path(tmp)/"audit.sqlite")) as audit, closing(connect()) as ledger:
        audit.executescript("""CREATE TABLE expected(topic TEXT,part INT,ofs INT,id TEXT,bronze INT DEFAULT 0,
            scored INT DEFAULT 0,ai REAL,e2e REAL,status TEXT,PRIMARY KEY(topic,part,ofs));
            CREATE INDEX expected_id ON expected(id);""")
        with (directory/"deliveries.jsonl").open() as delivery:
            audit.executemany("INSERT INTO expected(topic,part,ofs,id) VALUES(?,?,?,?)",
                              ((r["topic"],r["partition"],r["offset"],r["id"]) for r in map(json.loads,delivery) if not r["error"]))
        # Wait against the durable source ledger; the independent evidence reads follow.
        deadline = time.monotonic()+timeout
        heads = audit.execute("SELECT topic,part,MAX(ofs) FROM expected GROUP BY topic,part").fetchall()
        while True:
            caught_up = all(ledger.execute("SELECT 1 FROM records WHERE topic=? AND part=? AND offset=?",c).fetchone() for c in heads)
            unsent = ledger.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
            if (caught_up and not unsent) or time.monotonic()>=deadline:
                break
            time.sleep(2)
        for topic,part,offset,uid in audit.execute("SELECT topic,part,ofs,id FROM expected"):
            r = ledger.execute("SELECT status FROM records WHERE topic=? AND part=? AND offset=?",(topic,part,offset)).fetchone()
            audit.execute("UPDATE expected SET status=? WHERE topic=? AND part=? AND ofs=?",(r[0] if r else None,topic,part,offset))
        for file in (DATA/"bronze").glob("batch-*/*.parquet"):
            for batch in pq.ParquetFile(file).iter_batches(columns=["topic","partition","offset","raw"]):
                for r in batch.to_pylist():
                    try:
                        body=json.loads(r["raw"])
                        uid=body.get("txn_id") or body.get("event_id")
                    except (ValueError,TypeError,AttributeError):
                        continue
                    audit.execute("UPDATE expected SET bronze=bronze+1 WHERE topic=? AND part=? AND ofs=? AND id=?",
                                  (r["topic"],r["partition"],r["offset"],uid))
        scan_scores(audit,timeout)
        def scalar(sql):
            return audit.execute(sql).fetchone()[0]
        accepted = "topic='upi_txn' AND status IN ('accepted','duplicate')"
        distinct = scalar(f"SELECT COUNT(DISTINCT id) FROM expected WHERE {accepted}")
        def percentile(key):
            n = scalar(f"SELECT COUNT(DISTINCT id) FROM expected WHERE {accepted} AND {key} IS NOT NULL")
            return scalar(f"SELECT {key} FROM expected WHERE {accepted} AND {key} IS NOT NULL GROUP BY id ORDER BY {key} LIMIT 1 OFFSET {max(0,(95*n+99)//100-1)}") if n else None
        missing_bronze = scalar("SELECT COUNT(*) FROM expected WHERE bronze=0")
        missing_decisions = scalar(f"SELECT COUNT(DISTINCT id) FROM expected WHERE {accepted} AND scored=0")
        unknown = scalar("SELECT COUNT(*) FROM expected WHERE status IS NULL")
        rejected = scalar("SELECT COUNT(*) FROM expected WHERE status IN ('invalid','late')")
        multi = scalar(f"SELECT COUNT(DISTINCT id) FROM expected WHERE {accepted} AND scored>1")
        result = {**summary,"acknowledged_unique_ids":scalar("SELECT COUNT(DISTINCT id) FROM expected"),
                  "acknowledged_by_topic":dict(audit.execute("SELECT topic,COUNT(*) FROM expected GROUP BY topic")),
                  "status_counts":dict(audit.execute("SELECT COALESCE(status,'unprocessed'),COUNT(*) FROM expected GROUP BY status")),
                  "expected_unique_decisions":distinct,"missing_bronze_offsets":missing_bronze,
                  "missing_scored_ids":missing_decisions,"unprocessed_offsets":unknown,"rejected_or_late":rejected,
                  "duplicate_scored_ids":multi,"duplicate_bronze_offsets":scalar("SELECT COUNT(*) FROM expected WHERE bronze>1"),
                  "missing_examples":[r[0] for r in audit.execute(f"SELECT DISTINCT id FROM expected WHERE bronze=0 OR status IS NULL OR ({accepted} AND scored=0) LIMIT 50")],
                  "ai_p95_ms":percentile("ai"),"end_to_end_p95_ms":percentile("e2e"),"kafka_lag":lag(ledger)}
        result["integrity_pass"] = (not any((missing_bronze,missing_decisions,unknown,rejected,multi,
              result["duplicate_bronze_offsets"],summary["failed"],summary["pending"])) and
              scalar("SELECT COUNT(*) FROM expected")==summary["acked"] and distinct>0 and caught_up and not unsent)
        result["latency_target_pass"] = bool(distinct and result["ai_p95_ms"] is not None and result["ai_p95_ms"]<500 and result["end_to_end_p95_ms"]<3000)
        result["rate_target_pass"] = summary["acknowledged_eps"] >= .95*summary["requested_eps"]
        result["pass"] = result["integrity_pass"] and (not latency_gate or (result["latency_target_pass"] and result["rate_target_pass"] and result["kafka_lag"]==0))
        print(json.dumps(result,indent=2),flush=True)
        (directory/"reconciliation.json").write_text(json.dumps(result,indent=2))
        return result


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("run")
    p.add_argument("--timeout",type=int,default=240)
    p.add_argument("--require-targets",action="store_true")
    args=p.parse_args()
    raise SystemExit(0 if reconcile(args.run,args.timeout,args.require_targets)["pass"] else 1)
