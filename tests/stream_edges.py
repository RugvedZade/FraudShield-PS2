"""Exercise malformed, duplicate, late and blocked inputs against the running Kafka pipeline."""
import json
import time
from contextlib import closing
from uuid import uuid4

from confluent_kafka import Consumer,TopicPartition

from common.connections import kafka_config,producer,redis_client
from streaming.store import connect


def main():
    stamp = time.time_ns()//1000000
    run = "edge-"+uuid4().hex
    payer,uid,payee = "u0001@synthetic","u0001","m0001@synthetic"
    # Same opaque ID on different topics must be independently accepted.
    event = {"event_id":run,"timestamp":stamp-100,"payer_vpa":payer,"user_id":uid,"event":"SIM_change","device_id":run}
    txn = {"txn_id":run,"timestamp":stamp,"payer_vpa":payer,"payee_vpa":payee,"amount":30000.0,"channel":"app",
           "ip_city":"Pune","lat":18.52,"lon":73.86,"device_id":run}
    messages = [("app_event",uid,json.dumps(event)),("upi_txn",payer,json.dumps(txn)),
                ("upi_txn",payer,json.dumps(txn)),("app_event",uid,json.dumps(event)),
                ("upi_txn",payer,"{broken"),("upi_txn",payer,json.dumps({**txn,"txn_id":run+"-old","timestamp":stamp-86400000})),
                ("upi_txn","incorrect",json.dumps({**txn,"txn_id":run+"-key"}))]
    cache=redis_client()
    cache.sadd("fs:blocked_devices",run)
    receipts=[]
    client=producer()
    try:
        # First record advances the previous-batch watermark even after a long idle period.
        warm={**event,"event_id":run+"-warm","event":"login","timestamp":stamp-1000}
        def ack(err,msg):
            if err: raise RuntimeError(str(err))
            receipts.append((msg.topic(),msg.partition(),msg.offset()))
        client.produce("app_event",key=uid,value=json.dumps(warm),on_delivery=ack)
        assert client.flush(20)==0
        def wait_for(coords):
            deadline=time.monotonic()+180
            with closing(connect()) as db:
                while time.monotonic()<deadline:
                    rows=[db.execute("SELECT status FROM records WHERE topic=? AND part=? AND offset=?",c).fetchone() for c in coords]
                    if all(rows) and not db.execute("SELECT 1 FROM outbox LIMIT 1").fetchone():
                        return [r[0] for r in rows]
                    time.sleep(.5)
            raise TimeoutError("Stream did not finish edge-case inputs")
        wait_for(receipts)
        receipts.clear()
        first_topic,first_key,first_payload=messages[0]
        client.produce(first_topic,key=first_key,value=first_payload,on_delivery=ack)
        assert client.flush(20)==0
        wait_for(receipts)
        for topic,key,payload in messages[1:]:
            client.produce(topic,key=key,value=payload,on_delivery=ack)
        assert client.flush(20)==0 and len(receipts)==len(messages)
        statuses=wait_for(receipts)
        counts={s:statuses.count(s) for s in set(statuses)}
        assert counts=={"accepted":2,"duplicate":2,"invalid":2,"late":1},counts
        with closing(connect()) as db:
            decision=db.execute("SELECT payload,features FROM decisions WHERE id=?",(run,)).fetchone()
            d=json.loads(decision[0])
            assert d["decision"]=="BLOCK" and len(d["top_3_reasons"])==3
            assert json.loads(decision[1])["sim_change_24h"]>=1
            assert db.execute("SELECT count(*) FROM decisions WHERE id=?",(run,)).fetchone()[0]==1
            assert cache.hget("fs:features:"+payer,"txn_id").decode()==run
            rejected={f"{c[0]}/{c[1]}/{c[2]}" for c,s in zip(receipts,statuses) if s in ("invalid","late")}
        reader=Consumer({**kafka_config(),"group.id":run,"enable.auto.commit":False})
        try:
            parts=reader.list_topics("dead_letter",timeout=5).topics["dead_letter"].partitions
            reader.assign([TopicPartition("dead_letter",p,reader.get_watermark_offsets(TopicPartition("dead_letter",p),timeout=5)[0]) for p in parts])
            reasons={}
            deadline=time.monotonic()+30
            while time.monotonic()<deadline and set(reasons)!=rejected:
                for msg in reader.consume(100,timeout=1):
                    if not msg.error() and msg.key().decode() in rejected:
                        reasons[msg.key().decode()]=json.loads(msg.value())["reason"]
            assert set(reasons)==rejected,reasons
        finally:
            reader.close()
        print(json.dumps({"run":run,"statuses":counts,"blocked_decision":d,"features":json.loads(decision[1]),
                          "dead_letters":reasons,"hot_store_id":run,"pass":True},indent=2))
    finally:
        cache.srem("fs:blocked_devices",run)


if __name__=="__main__":
    main()
