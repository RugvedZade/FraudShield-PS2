import asyncio
import json
import os
import secrets
import tempfile
import threading
import time
import logging
from urllib.parse import urlsplit
from contextlib import asynccontextmanager, closing, suppress
from pathlib import Path
from typing import Literal
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from fastapi import Depends, FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field

from api import views
from common.connections import producer, readiness, redis_client
from common.internal import TOKEN_PATH, initialize_token
from simulator.events import CITIES
from streaming.store import DATA, DDL, SCHEMA, Processor, connect
from streaming.bronze import persist

lock = threading.Lock()
engine = None
publisher = None
subscribers = set()
changed = None


def runtime():
    global engine, publisher
    if engine is None:
        engine = Processor(redis_client())
        publisher = producer()
    return engine


@asynccontextmanager
async def lifespan(app):
    global changed
    changed = asyncio.Event()
    initialize_token()
    with closing(connect()) as db, db:
        db.executescript(SCHEMA+DDL+"""
            CREATE TABLE IF NOT EXISTS intents(id TEXT PRIMARY KEY, request TEXT, payload TEXT);
        """)
    task = asyncio.create_task(broadcast())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


app = FastAPI(title="FraudShield",lifespan=lifespan)


@app.middleware("http")
async def request_log(request, call_next):
    started = time.perf_counter()
    response = await call_next(request)
    logging.getLogger("uvicorn.error").info(json.dumps({"method":request.method,
        "path":request.url.path,"status":response.status_code,
        "elapsed_ms":round((time.perf_counter()-started)*1000,2)}))
    return response


async def broadcast():
    while True:
        try:
            await asyncio.wait_for(changed.wait(),timeout=10)
        except asyncio.TimeoutError:
            pass
        changed.clear()
        if not subscribers:
            continue
        try:
            state = await asyncio.to_thread(views.snapshot)
        except Exception:
            state = {"type":"error","message":"Live snapshot temporarily unavailable"}
        for queue in tuple(subscribers):
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(state)


@app.get("/health")
def health():
    try:
        return {"status":"ready",**readiness()}
    except Exception as exc:
        raise HTTPException(503,"Infrastructure unavailable") from exc


class Batch(BaseModel):
    records: list[dict] = Field(min_length=1, max_length=20000)

def internal_access(x_service_token: str = Header(default="")):
    if not secrets.compare_digest(x_service_token,TOKEN_PATH.read_text().strip()):
        raise HTTPException(403,"Service authentication required")

@app.post("/internal/process", include_in_schema=False, dependencies=[Depends(internal_access)])
async def process(batch: Batch):
    def work():
        with lock:
            current = runtime()
            directory = persist(DATA/"bronze",batch.records)
            current.process(batch.records)
            current.deliver(publisher)
            return directory
    directory = await asyncio.to_thread(work)
    changed.set()
    return {"records":len(batch.records),"bronze":directory}


def assessment_batch_metrics():
    latest = DATA / "batch" / "LATEST.json"

    if not latest.exists():
        return {}

    try:
        manifest = json.loads(
            latest.read_text(encoding="utf-8")
        )

        gold = DATA / manifest["gold"]

        tables = [
            "daily",
            "city",
            "channel",
            "hourly",
            "decisions"
        ]

        gold_rows = 0

        for table in tables:
            files = list(
                (gold / table).glob("part-*.parquet")
            )

            if not files:
                raise ValueError(
                    f"Missing Gold table: {table}"
                )

            for file in files:
                gold_rows += pq.ParquetFile(
                    file
                ).metadata.num_rows

        quality = manifest["quality"]

        checks = [
            "missing_scores" in quality,
            "missing_required" in quality,
            "amount_outliers_over_100k" in quality,
            (
                "ledger_offsets" in quality
                and "bronze_offsets_matched" in quality
            )
        ]

        return {
            "gold_rows": gold_rows,
            "dq_checks": sum(checks)
        }

    except Exception as error:
        logging.getLogger(__name__).warning(
            "Batch metrics unavailable: %s", error
        )
        return {}


@app.get("/metrics")
def metrics():
    with closing(connect()) as db:
        result = views.metrics(db)

    result["ws_clients"] = len(subscribers)
    result.update(assessment_batch_metrics())

    return result


@app.post("/internal/export", include_in_schema=False, dependencies=[Depends(internal_access)])
def export_batch():
    from batch.export import snapshot
    return snapshot()


class GraphInput(BaseModel):
    rows: list[dict[str,str]] = Field(max_length=2500)


@app.post("/internal/graph", include_in_schema=False, dependencies=[Depends(internal_access)])
def save_graph(request: GraphInput):
    from batch.export import publish_graph
    from batch.graph import network
    result = network(request.rows,int(os.getenv("GRAPH_MAX_NODES","180")))
    publish_graph(result)
    return result


@app.get("/transactions")
def transactions():
    with closing(connect()) as db:
        return views.recent(db)


@app.get("/transactions/{txn_id}")
def transaction(txn_id: str):
    with closing(connect()) as db:
        row = db.execute("SELECT payload FROM decisions WHERE id=?",(txn_id,)).fetchone()
        if row:
            return json.loads(row[0])
        raise HTTPException(404,"Decision pending or unknown")


@app.get("/alerts")
def alerts():
    with closing(connect()) as db:
        return views.recent(db,True)


@app.get("/network")
def graph():
    with closing(connect()) as db:
        return views.graph(db)


@app.get("/catalog")
def catalog():
    with lock:
        current = runtime()
        return {"payers":list(current.users),"payees":list(current.merchants),"cities":list(CITIES)}


def send(topic, rows):
    client = producer()
    errors = []
    receipts = []
    def ack(err,msg):
        if err:
            errors.append(str(err))
        else:
            receipts.append({"topic":msg.topic(),"partition":msg.partition(),"offset":msg.offset()})
    for key,e in rows:
        client.produce(topic,key=key,value=json.dumps(e),on_delivery=ack)
    if client.flush(20) or errors or len(receipts) != len(rows):
        raise HTTPException(503,"Broker delivery incomplete")
    return receipts


class Payment(BaseModel):
    payer_vpa: str = Field(max_length=160)
    payee_vpa: str = Field(max_length=160)
    amount: float = Field(gt=0,le=10000000,allow_inf_nan=False,multiple_of=0.01)
    channel: Literal["app","QR","collect"] = "app"
    ip_city: str | None = None
    request_id: str = Field(default_factory=lambda:uuid4().hex, pattern=r"^[A-Za-z0-9_-]{1,80}$")


def payment_event(current, payer, payee, amount, uid, channel="app", city=None):
    import h3
    user = current.users[payer]
    city = city or user["home_city"]
    lat,lon = CITIES[city]
    return {"txn_id":uid,"payer_vpa":payer,"payee_vpa":payee,"amount":amount,"channel":channel,
            "device_id":"device-"+user["user_id"],"ip_city":city,"lat":lat,"lon":lon,
            "h3_cell":h3.latlng_to_cell(lat,lon,8),"timestamp":time.time_ns()//1000000}


@app.post("/payment", status_code=202)
def payment(req: Payment):
    with lock:
        current = runtime()
        if req.payer_vpa not in current.users or req.payee_vpa not in current.merchants or (req.ip_city and req.ip_city not in CITIES):
            raise HTTPException(422,"Select an account, merchant and city from the synthetic catalog")
        uid = "payment-"+req.request_id
        signature = req.model_dump_json()
        with closing(connect()) as db, db:
            row = db.execute("SELECT request,payload FROM intents WHERE id=?",(uid,)).fetchone()
            if row and row[0] != signature:
                raise HTTPException(409,"Request ID already used with different payment details")
            event = json.loads(row[1]) if row else payment_event(current,req.payer_vpa,req.payee_vpa,req.amount,uid,req.channel,req.ip_city)
            db.execute("INSERT OR IGNORE INTO intents VALUES(?,?,?)",(uid,signature,json.dumps(event)))
            existing = db.execute("SELECT payload FROM decisions WHERE id=?",(uid,)).fetchone()
            if existing:
                return json.loads(existing[0])
    receipts = send("upi_txn",[(req.payer_vpa,event)])
    return {"txn_id":uid,"decision":"PENDING","receipt":receipts[0]}


@app.post("/simulate/mule-ring",status_code=202)
def mule():
    with lock:
        current = runtime()
        payer = next(iter(current.users))
        run = uuid4().hex[:12]
        events = [payment_event(current,payer,f"ring-{run}-{i}@synthetic",26000+i*110,
                                f"mule-{run}-{i}") for i in range(15)]
        for e in events:
            e["is_fraud_label"] = 1
    receipts = send("upi_txn",[(payer,e) for e in events])
    return {"scenario_id":run,"payer_vpa":payer,"txn_ids":[e["txn_id"] for e in events],"receipts":receipts}


class Feedback(BaseModel):
    txn_id: str = Field(max_length=160)
    action: Literal["confirm_fraud","false_alarm"]


@app.post("/feedback",status_code=201)
def feedback(req: Feedback):
    with closing(connect()) as db:
        r = db.execute("SELECT ts,features FROM decisions WHERE id=?",(req.txn_id,)).fetchone()
    if not r:
        raise HTTPException(404,"Transaction is unknown")
    review = {"feedback_id":uuid4().hex,"txn_id":req.txn_id,"timestamp":r[0],"features":r[1],
              "reviewed_ms":time.time_ns()//1000000,"label":int(req.action=="confirm_fraud"),"action":req.action}
    folder = DATA/"feedback/labels.parquet"
    folder.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=folder,prefix=".staging-") as tmp:
        path = Path(tmp)/"label.parquet"
        pq.write_table(pa.Table.from_pylist([review]),path)
        path.rename(folder/(review["feedback_id"]+".parquet"))
    return {"feedback_id":review["feedback_id"],"action":req.action}


@app.websocket("/ws/live")
async def live(ws: WebSocket, txn_id: str = ""):
    origin = ws.headers.get("origin")
    if origin and urlsplit(origin).hostname not in {"localhost","127.0.0.1","::1"}:
        await ws.close(code=1008)
        return
    await ws.accept()
    queue = asyncio.Queue(maxsize=1)
    subscribers.add(queue)
    try:
        state = await asyncio.to_thread(views.snapshot)
        while True:
            if txn_id:
                with closing(connect()) as db:
                    row = db.execute("SELECT payload FROM decisions WHERE id=?", (txn_id,)).fetchone()
                state = {**state, "watched": json.loads(row[0]) if row else None}
            await asyncio.wait_for(ws.send_json(state),timeout=10)
            state = await queue.get()
    except (WebSocketDisconnect, asyncio.TimeoutError, RuntimeError, OSError):
        pass
    finally:
        subscribers.discard(queue)
