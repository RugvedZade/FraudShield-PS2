import argparse
import json
import os
import sqlite3
import tempfile
from bisect import bisect_left, bisect_right
from itertools import islice
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import xgboost as xgb
from sklearn.metrics import (average_precision_score, confusion_matrix, f1_score,
                             precision_score, recall_score, roc_auc_score)

from common.features import DAY, FEATURES, SCHEMA, features, observe
from ml.model import MODELS

DATA = Path(os.getenv("DATA_ROOT", "/workspace/data"))
REF = DATA / "reference"


def tables():
    def load(name):
        return pq.read_table(REF / (name + ".parquet")).to_pylist()
    return ({u["payer_vpa"]: u for u in load("customer_kyc")},
            {m["payee_vpa"]: m for m in load("merchants")},
            sorted(load("historical_txns_90d"), key=lambda e: e["timestamp"]))


def examples(feedback, paysim=None, paysim_limit=10000):
    users, merchants, history = tables()
    reference_ms = (history[-1]["timestamp"] // DAY + 1) * DAY
    if paysim:
        from ml.paysim import transform
        if paysim_limit <= 0:
            raise ValueError("PaySim row limit must be positive")
        history.extend(islice(transform(paysim,users,merchants,history[0]["timestamp"]),paysim_limit))
        history.sort(key=lambda e:(e["timestamp"],e["txn_id"]))
    db = sqlite3.connect(":memory:")
    db.executescript(SCHEMA)
    result = []
    for e in history:
        vector = features(db, e, users[e["payer_vpa"]], merchants[e["payee_vpa"]], reference_ms)
        result.append((e["timestamp"], vector, e["is_fraud_label"]))
        observe(db, e)
    db.close()
    first_review = None
    if feedback:
        # Feedback files contain the frozen features captured at original scoring time.
        latest = {}
        for file in sorted((DATA / "feedback/labels.parquet").glob("*.parquet")):
            for r in pq.read_table(file).to_pylist():
                if r["txn_id"] not in latest or r["reviewed_ms"] > latest[r["txn_id"]]["reviewed_ms"]:
                    latest[r["txn_id"]] = r
        if not latest:
            raise ValueError("No validated analyst feedback is available")
        first_review = min(r["reviewed_ms"] for r in latest.values())
        with sqlite3.connect(os.getenv("STATE_DB","/state/decisions.sqlite")) as live:
            for uid,ts,vector,label in live.execute("SELECT id,ts,features,label FROM decisions"):
                review = latest.get(uid)
                if review:
                    # A reviewed label can enter training only after the review was made.
                    result.append((max(ts,review["reviewed_ms"]),json.loads(vector),review["label"]))
                elif label is not None:
                    result.append((ts,json.loads(vector),label))
    return sorted(result, key=lambda row: row[0]),first_review,reference_ms


def train(version, feedback=False, paysim=None, paysim_limit=10000):
    if not version.isalnum():
        raise ValueError("Use an alphanumeric version")
    MODELS.mkdir(parents=True, exist_ok=True)
    path = MODELS / version
    if path.exists():
        raise FileExistsError(f"Version already exists: {path}")
    rows,first_review,reference_ms = examples(feedback,paysim,paysim_limit)
    X = np.asarray([[r[1][key] for key in FEATURES] for r in rows], dtype=np.float32)
    y = np.array([r[2] for r in rows])
    times = [r[0] for r in rows]
    a = bisect_left(times,times[int(len(y)*0.7)])
    if first_review is not None:
        a = max(a,bisect_right(times,first_review))
    if a+2>=len(y):
        raise ValueError("Collect later labeled observations for chronological validation and testing")
    b = bisect_left(times,times[(a+len(y))//2])
    if any(len(set(segment))<2 for segment in (y[:a],y[a:b],y[b:])):
        raise ValueError("Both classes are required in each chronological split")
    def matrix(lo, hi):
        return xgb.DMatrix(X[lo:hi], label=y[lo:hi], feature_names=list(FEATURES), nthread=1)
    bst = xgb.train({"objective":"binary:logistic","max_depth":3,"eta":0.09,"nthread":1,
                     "seed":42,"tree_method":"hist","scale_pos_weight":float((a-y[:a].sum())/max(1,y[:a].sum()))},
                    matrix(0,a), num_boost_round=50)
    val = bst.predict(matrix(a,b))
    threshold = float(max(np.linspace(.10,.95,86), key=lambda t: f1_score(y[a:b], val>=t, zero_division=0)))
    prob = bst.predict(matrix(b,len(y)))
    true, pred = y[b:], prob >= threshold
    cm = confusion_matrix(true, pred, labels=[0,1])
    tn, fp, fn, tp = cm.ravel()
    report = {"version":version,"features":list(FEATURES),"reference_ms": reference_ms,
              "splits":[a,b-a,len(y)-b],"split_utc_ms":[rows[a][0],rows[b][0]],"threshold":threshold,
              "confusion_matrix":cm.tolist(),"precision":precision_score(true,pred,zero_division=0),
              "recall":recall_score(true,pred,zero_division=0),"f1":f1_score(true,pred,zero_division=0),
              "roc_auc":roc_auc_score(true,prob),"pr_auc":average_precision_score(true,prob),
              "false_positive_rate":float(fp/max(1,fp+tn)),"feedback_included":feedback,
              "paysim_source":Path(paysim).name if paysim else None}
    with tempfile.TemporaryDirectory(dir=MODELS) as tmp:
        bundle = Path(tmp) / version
        bundle.mkdir()
        bst.save_model(bundle / "model.ubj")
        (bundle / "evaluation.json").write_text(json.dumps(report, indent=2))
        bundle.rename(path)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--version", default="v1")
    parser.add_argument("--feedback", action="store_true")
    parser.add_argument("--paysim", help="Optional synthetic PaySim CSV mounted inside the container")
    parser.add_argument("--paysim-limit", type=int, default=10000)
    args = parser.parse_args()
    train(args.version, args.feedback,args.paysim,args.paysim_limit)
