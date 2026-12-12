import os
import sys
import tempfile
from uuid import uuid4

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("FraudShield-infrastructure").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
try:
    if sys.argv[1] == "batch":
        with tempfile.TemporaryDirectory(dir="/data") as directory:
            path = directory + "/sample"
            spark.range(3).write.parquet(path)
            if sorted(r.id for r in spark.read.parquet(path).collect()) != [0, 1, 2]:
                raise RuntimeError("Parquet readback failed")
            print("PASS PySpark batch Parquet round trip")
    else:
        marker = str(uuid4())
        settings = {"kafka.bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]}
        spark.createDataFrame([(marker,)], ["value"]).write.format("kafka").options(**settings).option(
            "topic", "infra_probe").option("kafka.acks", "all").option("kafka.enable.idempotence", "true").save()
        with tempfile.TemporaryDirectory(dir="/checkpoints") as checkpoint:
            stream = spark.readStream.format("kafka").options(**settings).option(
                "subscribe", "infra_probe").option("startingOffsets", "earliest").load()
            query = stream.selectExpr("CAST(value AS STRING) AS value").where(
                stream.value.cast("string") == marker).writeStream.format("memory").queryName(
                "probe_results").option("checkpointLocation", checkpoint).trigger(availableNow=True).start()
            if not query.awaitTermination(90):
                query.stop()
                raise RuntimeError("Spark Kafka read timed out")
            if spark.table("probe_results").count() != 1:
                raise RuntimeError("Spark Kafka readback failed")
            print("PASS Spark Structured Streaming Kafka round trip")
finally:
    spark.stop()
