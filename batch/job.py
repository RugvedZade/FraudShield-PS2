import json
import os
import time
from pathlib import Path
from urllib.request import Request, urlopen

from pyspark.sql import SparkSession, functions as F
from common.internal import headers


def post(route, data):
    request = Request("http://api:8000/internal/"+route,data=json.dumps(data).encode(),
                      headers=headers())
    with urlopen(request,timeout=180) as response:
        return json.load(response)


def run(spark):
    run_id = post("export",{})["run"]
    root = Path("/workspace/data")
    inputs = root/"batch/inputs"/run_id
    silver, gold = [root/layer/"runs"/run_id for layer in ("silver","gold")]
    gold.mkdir(parents=True)
    kafka = spark.read.parquet(str(root/"bronze"/"batch-*"))
    ledger = spark.read.parquet(str(inputs/"records.parquet"))
    records = kafka.join(ledger,["topic","partition","offset"],"inner").dropDuplicates(["topic","partition","offset"]).cache()
    counts = {r.status:r["count"] for r in records.groupBy("status").count().collect()}
    valid = records.filter("status='accepted'")
    schema = ("txn_id string,event_id string,payer_vpa string,payee_vpa string,amount double,ip_city string,"
              "lat double,lon double,device_id string,channel string,timestamp long,is_fraud_label int,"
              "event string,user_id string,h3_cell string")
    flat = valid.select("topic",F.from_json("raw",schema).alias("e")).select("topic","e.*")
    tx = flat.filter("topic='upi_txn'").drop("event","event_id","user_id","topic").dropDuplicates(["txn_id"])
    apps = flat.filter("topic='app_event'").select("event_id","user_id","payer_vpa","event","device_id","timestamp").dropDuplicates(["event_id"])
    scores = spark.read.parquet(str(inputs/"decisions.parquet")).select("txn_id",F.from_json("payload",
        "decision string,fraud_score double,model_version string,scoring_timestamp long,inference_latency_ms double,end_to_end_latency_ms double,top_3_reasons array<struct<feature:string,contribution:double,value:double>>").alias("s")).select("txn_id","s.*")
    clean = tx.join(scores,"txn_id","left").withColumn("day",F.to_date(F.expr("timestamp_millis(timestamp)"))).withColumn(
        "hour",F.hour(F.expr("timestamp_millis(timestamp)"))).cache()

    def save(df,path):
        df.coalesce(1).write.parquet(str(path))
    save(clean,silver/"transactions")
    save(apps,silver/"app_events")
    save(scores,silver/"decisions")
    for name,keys in [("daily",["day"]),("city",["ip_city"]),("channel",["channel"]),("hourly",["day","hour"])]:
        save(clean.groupBy(*keys).agg(F.count("*").alias("transactions"),F.sum("amount").alias("amount"),
             F.avg("is_fraud_label").alias("fraud_rate"),F.count("is_fraud_label").alias("labeled")),gold/name)
    save(clean.groupBy("day","decision").count(),gold/"decisions")
    def count_if(expr):
        return F.count(F.when(F.expr(expr),1))
    row = clean.agg(F.count("*").alias("transactions"),count_if("decision IS NULL").alias("missing_scores"),
        count_if("payer_vpa IS NULL OR payee_vpa IS NULL OR amount IS NULL").alias("missing_required"),
        count_if("amount > 100000").alias("amount_outliers_over_100k"),
        count_if("is_fraud_label=1 AND decision!='APPROVE'").alias("tp"),count_if("is_fraud_label=0 AND decision!='APPROVE'").alias("fp"),
        count_if("is_fraud_label=1 AND decision='APPROVE'").alias("fn"),count_if("is_fraud_label=0 AND decision='APPROVE'").alias("tn")).first().asDict()
    tp,fp,fn,tn = [row[k] for k in ("tp","fp","fn","tn")]
    def ratio(a,b):
        return a/b if b else None
    quality = {**row,"input_status":counts,"apps":apps.count(),"ledger_offsets":ledger.count(),
        "bronze_offsets_matched":sum(counts.values()),"precision":ratio(tp,tp+fp),"recall":ratio(tp,tp+fn),
        "f1":ratio(2*tp,2*tp+fp+fn),"false_positive_rate":ratio(fp,fp+tn)}
    if quality["bronze_offsets_matched"] != quality["ledger_offsets"] or row["missing_scores"]:
        raise RuntimeError(f"Batch reconciliation failed: {quality}")
    window_ms = int(os.getenv("GRAPH_WINDOW_MIN","120"))*60000
    recent = clean.where(F.col("timestamp") >= time.time_ns()//1000000-window_ms).orderBy(F.desc("timestamp")).limit(2500)
    graph = post("graph",{"rows":[r.asDict() for r in recent.select("payer_vpa","payee_vpa").collect()]})
    (gold/"graph.json").write_text(json.dumps(graph,indent=2))
    (gold/"quality.json").write_text(json.dumps(quality,indent=2))
    manifest = {"run":run_id,"silver":str(silver.relative_to(root)),"gold":str(gold.relative_to(root)),"quality":quality,
                "suspicious_accounts":graph["suspicious"],"silver_schema":clean.schema.simpleString()}
    path = root/"batch"/("manifest-"+run_id+".json")
    path.write_text(json.dumps(manifest,indent=2))
    tmp = root/"batch"/("latest-"+run_id+".tmp")
    tmp.write_text(path.read_text())
    tmp.replace(root/"batch/LATEST.json")
    print("BATCH_COMPLETE",json.dumps(manifest),flush=True)
    records.unpersist()
    clean.unpersist()


if __name__ == "__main__":
    spark = SparkSession.builder.appName("FraudShield-batch").config("spark.sql.session.timeZone","UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark)
    finally:
        spark.stop()
