"""Synthetic UPI identities, locations and event generation. Timestamps are UTC milliseconds."""
import random
from uuid import UUID, uuid4

CITIES = {"Mumbai": (19.076, 72.878), "Delhi": (28.614, 77.209),
          "Bengaluru": (12.972, 77.595), "Chennai": (13.083, 80.270),
          "Pune": (18.520, 73.857), "Hyderabad": (17.385, 78.487)}
APP_EVENTS = ("login", "OTP_fail", "SIM_change", "new_device", "password_reset")


def transaction(user, merchant, rng, timestamp, event_id=None, amount=None):
    import h3
    fraud = rng.random() < 0.016
    away = rng.random() < (0.72 if fraud else 0.06)
    city = rng.choice(list(CITIES)) if away else user["home_city"]
    lat, lon = CITIES[city]
    lat += rng.uniform(-0.035, 0.035)
    lon += rng.uniform(-0.035, 0.035)
    if amount is None:
        amount = min(180000, max(2, rng.lognormvariate(9.65 if fraud else 6.62, 1.18)))
    unfamiliar = rng.random() < (0.72 if fraud else 0.055)
    device = f"device-{user['user_id']}" if not unfamiliar else f"device-alt-{rng.randrange(6000)}"
    return {"txn_id": event_id or str(uuid4()), "payer_vpa": user["payer_vpa"],
            "payee_vpa": merchant["payee_vpa"], "amount": round(amount, 2), "device_id": device,
            "ip_city": city, "lat": lat, "lon": lon, "h3_cell": h3.latlng_to_cell(lat, lon, 8),
            "channel": rng.choice(["app", "QR", "collect"]), "timestamp": timestamp,
            "is_fraud_label": int(fraud)}


def event_stream(users, merchants, seed, start, rate, namespace):
    rng = random.Random(seed)
    previous = None
    for index in range(2**63):
        ts = start + round(index * 1000 / rate)
        if rng.random() < 0.18:
            ts -= rng.randint(1000, 5000)
        user = rng.choice(users)
        uid = f"{namespace}-{UUID(int=rng.getrandbits(128))}"
        if previous and rng.random() < 0.01:
            yield previous
            continue
        if rng.random() < 0.22:
            event = {"event_id": uid, "user_id": user["user_id"], "payer_vpa": user["payer_vpa"],
                     "event": rng.choice(APP_EVENTS), "device_id": f"device-{user['user_id']}", "timestamp": ts}
            previous = ("app_event", user["user_id"], event)
        else:
            event = transaction(user, rng.choice(merchants), rng, ts, uid)
            previous = ("upi_txn", user["payer_vpa"], event)
        yield previous
