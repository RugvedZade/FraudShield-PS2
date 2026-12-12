import os

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from redis import Redis

TOPICS = ("upi_txn", "app_event", "scored_txn", "dead_letter")
PROBE_TOPIC = "infra_probe"


def kafka_config():
    return {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]}


def producer():
    return Producer({
        **kafka_config(),
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 15000,
    })


def redis_client():
    return Redis.from_url(os.environ["REDIS_URL"], socket_connect_timeout=3, socket_timeout=3)


def readiness():
    meta = AdminClient(kafka_config()).list_topics(timeout=5)
    if len(meta.brokers) != 3:
        raise RuntimeError("Kafka requires three registered brokers")
    for name in TOPICS:
        topic = meta.topics.get(name)
        if not topic or topic.error or len(topic.partitions) < 3:
            raise RuntimeError(f"Topic unavailable: {name}")
        if any(p.leader < 0 or len(p.isrs) < 2 for p in topic.partitions.values()):
            raise RuntimeError(f"Topic below minimum ISR: {name}")
    return {"brokers": len(meta.brokers), "topics": len(TOPICS), "redis": redis_client().ping()}
