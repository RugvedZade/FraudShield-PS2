import argparse
import json
import os
import time
from itertools import islice
from pathlib import Path
from uuid import uuid4

from common.connections import producer
from simulator.events import event_stream
from simulator.reference import rows


def run(args):
    if args.rate <= 0 or (args.count is not None and args.count <= 0):
        raise ValueError("rate and count must be positive")
    users, merchants = rows("customer_kyc"), rows("merchants")
    run_id = args.run_id or uuid4().hex
    folder = Path("/workspace/data/runs") / run_id
    folder.mkdir(parents=True, exist_ok=False)
    client = producer()
    events = event_stream(users, merchants, args.seed, args.start_ms or int(time.time()*1000), args.rate, run_id)
    counts = {"acked": 0, "failed": 0}
    with (folder / "deliveries.jsonl").open("x", buffering=1) as out:
        def delivery(err, msg, event_id):
            counts["failed" if err else "acked"] += 1
            out.write(json.dumps({"id": event_id, "topic": msg.topic(), "partition": msg.partition(),
                                  "offset": msg.offset(), "error": str(err) if err else None}) + "\n")
        start = time.monotonic()
        try:
            for index, (topic, key, event) in enumerate(islice(events, args.count)):
                pause = start + index / args.rate - time.monotonic()
                if pause > 0:
                    time.sleep(pause)
                uid = event.get("txn_id") or event["event_id"]
                while True:
                    try:
                        client.produce(topic, key=key, value=json.dumps(event),
                                       on_delivery=lambda err, msg, uid=uid: delivery(err, msg, uid))
                        break
                    except BufferError:
                        client.poll(0.1)
                client.poll(0)
        finally:
            pending = client.flush(30)
            summary = {"run_id": run_id, "requested_eps": args.rate, **counts, "pending": pending,
                       "acknowledged_eps": counts["acked"] / max(0.001, time.monotonic()-start)}
            (folder / "summary.json").write_text(json.dumps(summary, indent=2))
            print(json.dumps(summary), flush=True)
        if pending or counts["failed"]:
            raise RuntimeError("Unacknowledged messages")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=float, default=float(os.getenv("EVENTS_PER_SECOND", "10")))
    p.add_argument("--count", type=int)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--run-id")
    p.add_argument("--start-ms", type=int)
    run(p.parse_args())
