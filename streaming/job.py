"""Kafka source offsets and Spark batch commits bracket immutable Bronze and idempotent scoring."""
import hashlib
import json
import os
import tempfile
from pathlib import Path
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession, functions as F
from common.internal import headers

spark = SparkSession.builder.appName("FraudShield-live").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
root = Path("/workspace/data/bronze")
root.mkdir(parents=True, exist_ok=True)


def microbatch(frame, batch_id):
    frame.persist()
    try:
        rows = [r.asDict() for r in frame.drop("event_time").collect()]
        if not rows:
            return
        rows.sort(key=lambda r: (r["event_ms"] or r["received"], r["topic"] != "app_event", r["partition"], r["offset"]))
        digest = hashlib.sha256(json.dumps(sorted((r["topic"],r["partition"],r["offset"]) for r in rows)).encode()).hexdigest()[:24]
        dest = root / ("batch-" + digest)
        if not dest.exists():
            with tempfile.TemporaryDirectory(dir=root, prefix=".stage-") as tmp:
                part = Path(tmp)/"records"
                frame.drop("event_time").coalesce(1).write.parquet(str(part))
                part.rename(dest)
        body = json.dumps({"records":rows}).encode()
        req = Request("http://api:8000/internal/process", data=body, headers=headers())
        with urlopen(req, timeout=240) as res:
            print("COMMITTED", batch_id, len(rows), dest.name, res.read().decode(), flush=True)
    finally:
        frame.unpersist()


source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers",os.environ["KAFKA_BOOTSTRAP_SERVERS"])
          .option("subscribe","upi_txn,app_event").option("startingOffsets","earliest")
          .option("maxOffsetsPerTrigger",os.getenv("SPARK_MAX_OFFSETS","600")).load())
events = (source.selectExpr("topic","partition","offset","CAST(key AS STRING) AS key","CAST(value AS STRING) AS raw",
                            "unix_millis(timestamp) AS received")
          .withColumn("event_ms",F.get_json_object("raw","$.timestamp").cast("long"))
          .withColumn("event_time",F.expr("timestamp_millis(CASE WHEN event_ms BETWEEN 1 AND received+60000 THEN event_ms ELSE received END)"))
          .withWatermark("event_time","2 minutes"))
writer = events.writeStream.foreachBatch(microbatch).option("checkpointLocation","/checkpoints/live-v1")
query = (writer.trigger(availableNow=True) if os.getenv("STREAM_ONCE") == "1" else writer.trigger(processingTime="2 seconds")).start()
query.awaitTermination()
