"""Map an explicitly supplied synthetic PaySim CSV to the shared UPI training schema."""
import csv
import hashlib
import math
from pathlib import Path

import h3

from simulator.events import CITIES


def bucket(value, size):
    return int.from_bytes(hashlib.sha256(value.encode()).digest()[:8],"big") % size


def transform(path, users, merchants, start_ms):
    required = {"step","type","amount","nameOrig","nameDest","isFraud"}
    payers, payees = sorted(users), sorted(merchants)
    with Path(path).open(newline="",encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        if not required.issubset(reader.fieldnames or ()):
            raise ValueError("PaySim CSV is missing required fields")
        for line,r in enumerate(reader,2):
            if r["type"] not in {"TRANSFER","CASH_OUT"}:
                continue
            amount = float(r["amount"])
            if not math.isfinite(amount) or amount<=0:
                continue
            step, label = int(r["step"]),int(r["isFraud"])
            if step < 1 or label not in (0,1):
                raise ValueError(f"Invalid PaySim step or label on line {line}")
            payer = payers[bucket(r["nameOrig"],len(payers))]
            user = users[payer]
            city = user["home_city"]
            lat,lon = CITIES[city]
            yield {"txn_id":f"paysim-{line}", "timestamp":start_ms+(step-1)*3600000,
                   "payer_vpa":payer,"payee_vpa":payees[bucket(r["nameDest"],len(payees))],
                   "amount":amount,"channel":"collect" if r["type"]=="CASH_OUT" else "app",
                   "device_id":"device-"+user["user_id"],"ip_city":city,"lat":lat,"lon":lon,
                   "h3_cell":h3.latlng_to_cell(lat,lon,8),"is_fraud_label":label}
