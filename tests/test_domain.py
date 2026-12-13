import json
import random
import sqlite3
from itertools import islice

import pytest

from batch.graph import network
from common.features import DAY, FEATURES, SCHEMA, features, observe
from simulator.events import event_stream, transaction
from streaming.store import validate
from ml.paysim import transform

USER={"user_id":"u-test","payer_vpa":"u-test@synthetic","home_city":"Pune","account_age_days":120,"kyc_verified":True}
MERCHANT={"payee_vpa":"m-test@synthetic","risk_tier":"low"}
NOW=1797180000000


def txn(uid="x",ts=NOW):
    return transaction(USER,MERCHANT,random.Random(4),ts,uid,100)


def test_window_and_event_time():
    db=sqlite3.connect(":memory:")
    db.executescript(SCHEMA)
    for uid,age in [("old",3600001),("hour",300001),("five",300000),("future",-1000)]:
        observe(db,txn(uid,NOW-age))
    observe(db,{"event_id":"sim","payer_vpa":USER["payer_vpa"],"timestamp":NOW-1000,"event":"SIM_change","device_id":"a"})
    result=features(db,txn(),USER,MERCHANT,NOW)
    assert list(result)==list(FEATURES)
    assert result["txn_count_5m"]==1 and result["amount_5m"]==100
    assert result["txn_count_1h"]==2 and result["amount_1h"]==200
    assert result["sim_change_24h"]==1 and result["new_payee"]==0
    other=txn()
    other["is_fraud_label"]=1-other["is_fraud_label"]
    assert features(db,other,USER,MERCHANT,NOW)==result
    db.close()


def test_seed_duplicates_jitter_and_keys():
    def sample():
        return list(islice(event_stream([USER],[MERCHANT],17,NOW,10,"replay"),3000))
    records=sample()
    assert records==sample()
    ids=[e.get("txn_id") or e["event_id"] for _,_,e in records]
    assert 0.004 < 1-len(set(ids))/len(ids) < .025
    assert any(records[i][2]["timestamp"] < records[i-1][2]["timestamp"] for i in range(1,len(records)))
    for topic,key,e in records:
        assert key==e["payer_vpa" if topic=="upi_txn" else "user_id"]


@pytest.mark.parametrize("field,value",[("amount",float("nan")),("lat",95),("channel","invalid"),("timestamp",NOW+60001)])
def test_rejected_inputs(field,value):
    invalid=txn()
    invalid[field]=value
    assert validate("upi_txn",invalid,USER["payer_vpa"],NOW,{USER["payer_vpa"]:USER},{MERCHANT["payee_vpa"]:MERCHANT})


def test_high_fanout():
    rows=[{"payer_vpa":"origin","payee_vpa":f"p{i}"} for i in range(15)]
    result=network(rows+rows,limit=20)
    assert result["suspicious"]==["origin"] and len(result["edges"])==15
    assert all(edge["count"]==2 for edge in result["edges"])


def test_paysim_transform(tmp_path):
    path=tmp_path/"sample.csv"
    path.write_text("step,type,amount,nameOrig,nameDest,isFraud\n1,TRANSFER,25,A,B,1\n2,DEBIT,10,B,A,0\n3,CASH_OUT,42,A,B,0\n")
    rows=list(transform(path,{USER["payer_vpa"]:USER},{MERCHANT["payee_vpa"]:MERCHANT},NOW))
    assert len(rows)==2 and rows[1]["timestamp"]==NOW+2*3600000
    assert rows[0]["payer_vpa"]==rows[1]["payer_vpa"] and rows[0]["is_fraud_label"]==1
    assert "nameOrig" not in rows[0]
