"""One durable transaction for deduplication, feature state, decisions and the publication outbox."""
import json
import math
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import h3

from common.features import SCHEMA, features, observe
from ml.model import Model
from ml.train import tables
from simulator.events import APP_EVENTS, CITIES

DB = Path(os.getenv("STATE_DB", "/state/decisions.sqlite"))
DATA = Path(os.getenv("DATA_ROOT", "/workspace/data"))
LATE_MS = int(os.getenv("LATENESS_MS", "120000"))
DDL = """
CREATE TABLE IF NOT EXISTS arrivals(topic TEXT, part INTEGER, offset INTEGER, received INTEGER,
    PRIMARY KEY(topic,part,offset));
CREATE INDEX IF NOT EXISTS arrivals_time ON arrivals(received);
CREATE TABLE IF NOT EXISTS records(
    topic TEXT, part INTEGER, offset INTEGER, id TEXT, status TEXT NOT NULL,
    PRIMARY KEY(topic,part,offset));
CREATE INDEX IF NOT EXISTS record_id ON records(id);
CREATE TABLE IF NOT EXISTS decisions(id TEXT PRIMARY KEY, ts INTEGER, scored INTEGER,
    payload TEXT NOT NULL, features TEXT NOT NULL, label INTEGER);
CREATE INDEX IF NOT EXISTS decisions_recent ON decisions(scored);
CREATE TABLE IF NOT EXISTS outbox(id TEXT PRIMARY KEY, topic TEXT NOT NULL, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS projection(id TEXT PRIMARY KEY, payer TEXT, ts INTEGER, features TEXT);
CREATE TABLE IF NOT EXISTS rejections(topic TEXT,part INTEGER,offset INTEGER,reason TEXT,raw TEXT,
    PRIMARY KEY(topic,part,offset));
"""


def connect():
    db = sqlite3.connect(DB, timeout=30)
    db.row_factory = sqlite3.Row
    return db


def initialize():
    users, merchants, history = tables()
    with closing(connect()) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA + DDL)
        db.execute("CREATE INDEX IF NOT EXISTS history_txn_cover ON history(payer,kind,ts,payee,device)")
        if not db.execute("SELECT 1 FROM kv WHERE k='seeded'").fetchone():
            for event in history:
                observe(db, event)
            db.execute("INSERT INTO kv VALUES('seeded','1')")
    return users, merchants, Model(os.getenv("MODEL_VERSION", "v1"))


def validate(topic, event, key, received, users, merchants):
    if not isinstance(event, dict):
        return "invalid JSON object"
    strings = ["payer_vpa", "device_id"]
    txn = topic == "upi_txn"
    strings += ["txn_id", "payee_vpa", "ip_city", "channel"] if txn else ["event_id", "user_id", "event"]
    if any(not isinstance(event.get(k), str) or not 0 < len(event[k]) <= 160 for k in strings):
        return "missing or invalid identifier"
    payer = event["payer_vpa"]
    if payer not in users or key != (payer if txn else users[payer]["user_id"]):
        return "unknown customer or invalid message key"
    ts = event.get("timestamp")
    if type(ts) is not int or not 0 < ts <= received + 60000:
        return "invalid timestamp"
    if not txn:
        if event["event"] not in APP_EVENTS or event["user_id"] != users[payer]["user_id"]:
            return "invalid app event"
        return None
    for k, low, high in [("amount", 0.001, 10000000), ("lat", -90, 90), ("lon", -180, 180)]:
        x = event.get(k)
        if type(x) not in (int,float) or not math.isfinite(x) or not low <= x <= high:
            return f"invalid {k}"
    if event["channel"] not in ("app", "QR", "collect") or event["ip_city"] not in CITIES:
        return "invalid channel or city"
    if event["payee_vpa"] not in merchants and not (event["payee_vpa"].startswith("ring-") and event["payee_vpa"].endswith("@synthetic")):
        return "unknown payee"
    if event.get("is_fraud_label") is not None and event["is_fraud_label"] not in (0,1):
        return "invalid label"
    event["h3_cell"] = h3.latlng_to_cell(event["lat"], event["lon"], 8)
    return None


class Processor:
    def __init__(self, cache):
        self.users, self.merchants, self.model = initialize()
        self.cache = cache

    def process(self, records):
        with closing(connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            watermark = db.execute("SELECT v FROM kv WHERE k='event_max'").fetchone()
            previous_max = int(watermark[0]) if watermark else 0
            max_time = previous_max
            pending_scores = []
            score_batch_size = max(1, min(256, int(os.getenv("SCORE_BATCH_SIZE", "4"))))
            for row in records:
                coord = (row["topic"], row["partition"], row["offset"])
                if db.execute("SELECT 1 FROM records WHERE topic=? AND part=? AND offset=?", coord).fetchone():
                    continue
                try:
                    event = json.loads(row["raw"])
                except (ValueError, TypeError):
                    event = {}
                error = row.get("schema_error") or validate(coord[0], event, row["key"], row["received"], self.users, self.merchants)
                id_field = "txn_id" if coord[0] == "upi_txn" else "event_id"
                uid = event.get(id_field) if isinstance(event, dict) else None
                uid = uid if isinstance(uid,str) else None
                status = "accepted"
                if not error and db.execute("SELECT 1 FROM records WHERE topic=? AND id=? AND status='accepted'", (coord[0],uid)).fetchone():
                    status = "duplicate"
                elif not error and event["timestamp"] < previous_max - LATE_MS:
                    error = "event beyond watermark"
                if error:
                    status = "late" if error == "event beyond watermark" else "invalid"
                    identifier = "/".join(map(str,coord))
                    db.execute("INSERT INTO rejections VALUES(?,?,?,?,?)", (*coord,error,row["raw"]))
                    db.execute("INSERT INTO outbox VALUES(?,?,?)", (identifier, "dead_letter",
                               json.dumps({**row, "reason":error})))
                elif status == "accepted":
                    if coord[0] == "upi_txn":
                        pending_scores.append(self.prepare_score(db, event, row["received"]))
                        if len(pending_scores) >= score_batch_size:
                            self.flush_scores(db, pending_scores)
                            pending_scores.clear()
                    observe(db,event,coord[0])
                    max_time = max(max_time, event["timestamp"])
                db.execute("INSERT INTO records VALUES(?,?,?,?,?)", (*coord, uid, status))
                db.execute("INSERT INTO arrivals VALUES(?,?,?,?)", (*coord,row["received"]))
            self.flush_scores(db, pending_scores)
            db.execute("INSERT OR REPLACE INTO kv VALUES('event_max',?)", (str(max_time),))

    def score(self, db, e, received):
        self.flush_scores(db, [self.prepare_score(db, e, received)])

    def prepare_score(self, db, e, received):
        start = time.perf_counter()
        user, merchant = self.users[e["payer_vpa"]], self.merchants.get(e["payee_vpa"], {"risk_tier":"medium"})
        values = features(db, e, user, merchant, self.model.config["reference_ms"])
        return e, received, start, values

    def flush_scores(self, db, pending):
        if not pending:
            return
        # Read blocked-device membership together; never skip the block rule.
        with self.cache.pipeline(transaction=False) as pipe:
            for e, _, _, _ in pending:
                pipe.sismember("fs:blocked_devices", e["device_id"])
            blocked = pipe.execute()
        predictions = self.model.score_many([
            (values, flag, e["amount"])
            for (e, _, _, values), flag in zip(pending, blocked, strict=True)
        ])
        for (e, received, start, values), prediction in zip(pending, predictions, strict=True):
            self.record_score(db, e, received, start, values, prediction)

    def record_score(self, db, e, received, start, values, prediction):
        prob, reasons, decision, rules = prediction
        took = (time.perf_counter()-start)*1000
        now = time.time_ns()//1000000
        result = {k:e[k] for k in ("txn_id","payer_vpa","payee_vpa","amount","timestamp","ip_city","channel","device_id")}
        result.update(fraud_score=prob, decision=decision, top_3_reasons=reasons, triggered_rules=rules, model_version=self.model.version,
                      scoring_timestamp=now, inference_latency_ms=took, end_to_end_latency_ms=now-received)
        encoded = json.dumps(result, allow_nan=False)
        db.execute("INSERT INTO decisions VALUES(?,?,?,?,?,?)", (e["txn_id"], e["timestamp"], now,
                   encoded, json.dumps(values), e.get("is_fraud_label")))
        db.execute("INSERT INTO projection VALUES(?,?,?,?)", (e["txn_id"],e["payer_vpa"],e["timestamp"],json.dumps(values)))
        db.execute("INSERT INTO outbox VALUES(?,?,?)", (e["txn_id"],"scored_txn",encoded))

    def deliver(self, producer):
        with closing(connect()) as db:
            while True:
                rows = db.execute("SELECT * FROM outbox ORDER BY rowid LIMIT 200").fetchall()
                if not rows:
                    break
                errors = []
                def acknowledged(err, msg):
                    if err:
                        errors.append(str(err))
                for r in rows:
                    producer.produce(r["topic"], key=r["id"], value=r["payload"], on_delivery=acknowledged)
                if producer.flush(20) or errors:
                    raise RuntimeError(f"Kafka outbox delivery incomplete: {errors[:2]}")
                with db:
                    for r in rows:
                        proj = db.execute("SELECT * FROM projection WHERE id=?", (r["id"],)).fetchone()
                        if proj:
                            key = "fs:features:"+proj["payer"]
                            # Single ordered writer; late records must not replace newer hot features.
                            latest = self.cache.hget(key, "timestamp")
                            if latest is None or int(latest) <= proj["ts"]:
                                self.cache.hset(key,mapping={"timestamp":proj["ts"],"values":proj["features"],"txn_id":r["id"]})
                                self.cache.expire(key, 86400)
                            self.cache.publish("fs:decisions",r["payload"])
                            db.execute("DELETE FROM projection WHERE id=?", (r["id"],))
                        db.execute("DELETE FROM outbox WHERE id=?", (r["id"],))
