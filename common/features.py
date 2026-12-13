"""Shared, point-in-time feature calculation for training, streaming and feedback."""
import math

import h3

DAY = 86400000
FEATURES = ("log_amount", "txn_count_5m", "amount_5m", "txn_count_1h", "amount_1h",
            "new_payee", "new_device", "distance_km", "speed_kmh", "h3_distance",
            "sim_change_24h", "otp_fail_24h", "reset_24h", "risky_events_24h",
            "account_age_days", "merchant_risk", "historical_txn_per_day", "away_city", "kyc_verified")
SCHEMA = """
CREATE TABLE IF NOT EXISTS history(
    id TEXT PRIMARY KEY, payer TEXT NOT NULL, ts INTEGER NOT NULL, kind TEXT NOT NULL,
    amount REAL, payee TEXT, device TEXT, lat REAL, lon REAL, cell TEXT);
CREATE INDEX IF NOT EXISTS history_payer_time ON history(payer,ts);
CREATE INDEX IF NOT EXISTS history_time ON history(ts);
"""


def observe(db, e, topic=None):
    is_txn = topic == "upi_txn" if topic else "txn_id" in e
    identifier = "txn:"+e["txn_id"] if is_txn else "app:"+e["event_id"]
    db.execute("INSERT OR IGNORE INTO history VALUES(?,?,?,?,?,?,?,?,?,?)",
               (identifier, e["payer_vpa"], e["timestamp"],
                "txn" if is_txn else e["event"], e.get("amount"), e.get("payee_vpa"), e["device_id"],
                e.get("lat"), e.get("lon"), e.get("h3_cell")))


def distance(a, b, c, d):
    delta_lat, delta_lon = math.radians(c-a), math.radians(d-b)
    term = math.sin(delta_lat/2)**2 + math.cos(math.radians(a))*math.cos(math.radians(c))*math.sin(delta_lon/2)**2
    return 12742 * math.asin(math.sqrt(min(1, term)))


def features(db, e, user, merchant, reference_ms):
    ts, payer = e["timestamp"], e["payer_vpa"]
    window = db.execute("""
        SELECT COUNT(CASE WHEN ts>=? AND kind='txn' THEN 1 END),
            COALESCE(SUM(CASE WHEN ts>=? AND kind='txn' THEN amount END),0),
            COUNT(CASE WHEN ts>=? AND kind='txn' THEN 1 END),
            COALESCE(SUM(CASE WHEN ts>=? AND kind='txn' THEN amount END),0),
            COUNT(CASE WHEN kind='SIM_change' THEN 1 END),
            COUNT(CASE WHEN kind='OTP_fail' THEN 1 END),
            COUNT(CASE WHEN kind='password_reset' THEN 1 END),
            COUNT(CASE WHEN kind NOT IN ('txn','login') THEN 1 END)
        FROM history WHERE payer=? AND ts>=? AND ts<=?
        """, (ts-300000, ts-300000, ts-3600000, ts-3600000, payer, ts-DAY, ts)).fetchone()
    seen = db.execute("""SELECT COUNT(*), MAX(payee=?), MAX(device=?)
                      FROM history WHERE payer=? AND ts>=? AND ts<=? AND kind='txn'""",
                      (e["payee_vpa"], e["device_id"], payer, ts-90*DAY, ts)).fetchone()
    last = db.execute("""SELECT ts,lat,lon,cell FROM history WHERE payer=? AND kind='txn' AND ts<=?
                      ORDER BY ts DESC,id DESC LIMIT 1""", (payer, ts)).fetchone()
    km = distance(last[1], last[2], e["lat"], e["lon"]) if last else 0
    speed = min(100000, km*3600000/max(1000, ts-last[0])) if last else 0
    cells = -1
    if last and last[3] and e.get("h3_cell"):
        try:
            cells = h3.grid_distance(last[3], e["h3_cell"])
        except h3.H3BaseException:
            pass
    age = max(0, user["account_age_days"] + (ts-reference_ms)//DAY)
    values = (math.log1p(e["amount"]), *window[:4], int(not seen[1]), int(not seen[2]),
              km, speed, cells, *window[4:], age, {"low":0,"medium":1,"high":2}[merchant["risk_tier"]],
              seen[0]/90, int(e["ip_city"] != user["home_city"]), int(user["kyc_verified"]))
    return dict(zip(FEATURES, values, strict=True))
