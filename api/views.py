import json
import math
import os
import threading
import time
from contextlib import closing

from confluent_kafka import Consumer, TopicPartition

from batch.graph import network
from common.connections import kafka_config
from streaming.store import connect

lag_lock = threading.Lock()
lag_cache = (0, (None,None))


def kafka_metrics(db):
    global lag_cache
    with lag_lock:
        if time.monotonic()-lag_cache[0] < 3:
            return lag_cache[1]
        c = Consumer({**kafka_config(),"group.id":"fraudshield-lag-reader","enable.auto.commit":False})
        try:
            total = 0
            recent_count = 0
            since = time.time_ns()//1000000 - 60000
            for topic in ("upi_txn","app_event"):
                parts = c.list_topics(topic,timeout=3).topics[topic].partitions
                starts = {p.partition:p.offset for p in c.offsets_for_times(
                    [TopicPartition(topic,part,since) for part in parts],timeout=3)}
                for part in parts:
                    low,high = c.get_watermark_offsets(TopicPartition(topic,part),timeout=2)
                    last = db.execute("SELECT MAX(offset) FROM records WHERE topic=? AND part=?",(topic,part)).fetchone()[0]
                    total += max(0,high-max(low, last+1 if last is not None else low))
                    if starts[part] >= 0:
                        recent_count += max(0,high-max(low,starts[part]))
            lag_cache = time.monotonic(),(total,recent_count/60)
        except Exception:
            lag_cache = time.monotonic(),(None,None)
        finally:
            c.close()
        return lag_cache[1]

def lag(db):
    return kafka_metrics(db)[0]

def p95(values):
    values = sorted(values)
    return values[math.ceil(len(values)*.95)-1] if values else None


def recent(db, alerts=False):
    clause = " WHERE json_extract(payload,'$.decision') != 'APPROVE'" if alerts else ""
    return [json.loads(r[0]) for r in db.execute("SELECT payload FROM decisions"+clause+" ORDER BY scored DESC,rowid DESC LIMIT 150")]


def graph(db):
    cutoff = time.time_ns()//1000000 - int(os.getenv("GRAPH_WINDOW_MIN","120"))*60000
    rows = [json.loads(r[0]) for r in db.execute("SELECT payload FROM decisions WHERE ts>=? ORDER BY ts DESC LIMIT 2500",(cutoff,))]
    return network(rows, int(os.getenv("GRAPH_MAX_NODES","180")))


def metrics(db):
    now = time.time_ns()//1000000
    decisions = dict(db.execute("SELECT json_extract(payload,'$.decision'),COUNT(*) FROM decisions GROUP BY 1"))
    samples = [json.loads(r[0]) for r in db.execute("SELECT payload FROM decisions ORDER BY scored DESC LIMIT 1000")]
    tp,fp,fn,tn = db.execute("""SELECT
        COUNT(CASE WHEN label=1 AND json_extract(payload,'$.decision')!='APPROVE' THEN 1 END),
        COUNT(CASE WHEN label=0 AND json_extract(payload,'$.decision')!='APPROVE' THEN 1 END),
        COUNT(CASE WHEN label=1 AND json_extract(payload,'$.decision')='APPROVE' THEN 1 END),
        COUNT(CASE WHEN label=0 AND json_extract(payload,'$.decision')='APPROVE' THEN 1 END) FROM decisions""").fetchone()
    backlog,rate = kafka_metrics(db)
    return {"as_of_ms":now,"total":sum(decisions.values()),"decisions":decisions,"events_per_second":rate,
            "kafka_lag":backlog,"ai_p95_ms":p95([r["inference_latency_ms"] for r in samples]),
            "end_to_end_p95_ms":p95([r["end_to_end_latency_ms"] for r in samples]),"latency_samples":len(samples),
            "precision":tp/(tp+fp) if tp+fp else None,"recall":tp/(tp+fn) if tp+fn else None,
            "f1":2*tp/(2*tp+fp+fn) if 2*tp+fp+fn else None,
            "false_positive_rate":fp/(fp+tn) if fp+tn else None,"evaluated":tp+fp+fn+tn,
            "processing":dict(db.execute("SELECT status,COUNT(*) FROM records GROUP BY status"))}


def snapshot():
    with closing(connect()) as db:
        return {"type":"snapshot","transactions":recent(db),"alerts":recent(db,True),"metrics":metrics(db),"network":graph(db)}
