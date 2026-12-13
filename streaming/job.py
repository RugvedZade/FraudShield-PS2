"""The Spark checkpoint advances after the atomic Bronze sink and scoring outbox succeed."""
import json
import os
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession, functions as F

from common.internal import headers

spark = SparkSession.builder.appName("FraudShield-live").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def microbatch(frame, batch_id):
    # maxOffsetsPerTrigger bounds driver memory. One Spark action reads the source once.
    rows = [r.asDict() for r in frame.drop("event_time").collect()]
    if not rows:
        return
    rows.sort(key=lambda r:(r["event_ms"] or r["received"],r["topic"]!="app_event",r["partition"],r["offset"]))
    req = Request("http://api:8000/internal/process",data=json.dumps({"records":rows}).encode(),headers=headers())
    with urlopen(req, timeout=240) as response:
        print("COMMITTED",batch_id,len(rows),response.read().decode(),flush=True)


schema = ("txn_id string,event_id string,payer_vpa string,payee_vpa string,amount double,device_id string,"
          "ip_city string,lat double,lon double,channel string,timestamp long,user_id string,event string")
source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers",os.environ["KAFKA_BOOTSTRAP_SERVERS"])
          .option("subscribe","upi_txn,app_event").option("startingOffsets","earliest")
          .option("maxOffsetsPerTrigger",os.getenv("SPARK_MAX_OFFSETS","600")).load())
events = (source.selectExpr("topic","partition","offset","CAST(key AS STRING) AS key","CAST(value AS STRING) AS raw",
                            "unix_millis(timestamp) AS received")
          .withColumn("parsed",F.from_json("raw",schema))
          .withColumn("event_ms",F.col("parsed.timestamp"))
          .withColumn("schema_error",F.expr("""CASE WHEN parsed.timestamp IS NULL OR parsed.device_id IS NULL
               OR parsed.payer_vpa IS NULL THEN 'missing common fields'
               WHEN topic='upi_txn' AND (parsed.txn_id IS NULL OR parsed.amount IS NULL
                 OR parsed.payee_vpa IS NULL OR parsed.lat IS NULL OR parsed.lon IS NULL) THEN 'invalid transaction schema'
               WHEN topic='app_event' AND (parsed.event_id IS NULL OR parsed.event IS NULL OR parsed.user_id IS NULL)
                 THEN 'invalid app schema' END""")).drop("parsed")
          .withColumn("event_time",F.expr("timestamp_millis(CASE WHEN event_ms BETWEEN 1 AND received+60000 THEN event_ms ELSE received END)"))
          .withWatermark("event_time","2 minutes"))
writer = events.writeStream.foreachBatch(microbatch).option("checkpointLocation","/checkpoints/live-v1")
trigger = {"availableNow":True} if os.getenv("STREAM_ONCE")=="1" else {"processingTime":"500 milliseconds"}
writer.trigger(**trigger).start().awaitTermination()
