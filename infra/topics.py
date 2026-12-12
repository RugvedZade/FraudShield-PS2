"""Idempotently create missing topics, reject incompatible existing data layouts."""
import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType

from common.connections import PROBE_TOPIC, TOPICS, kafka_config


def initialize():
    admin = AdminClient(kafka_config())
    names = (*TOPICS, PROBE_TOPIC)
    meta = admin.list_topics(timeout=5)
    if len(meta.brokers) != 3:
        raise RuntimeError("Waiting for all three brokers")
    missing = []
    for name in names:
        config = {"min.insync.replicas": "2"}
        if name == PROBE_TOPIC:
            config["retention.ms"] = "3600000"
        if name not in meta.topics:
            missing.append(NewTopic(name, 3, 3, config=config))
    if missing:
        for future in admin.create_topics(missing, request_timeout=10).values():
            try:
                future.result()
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
    meta = admin.list_topics(timeout=5)
    resources = [ConfigResource(ResourceType.TOPIC, n) for n in names]
    for resource, future in admin.describe_configs(resources, request_timeout=6).items():
        name = resource.name
        parts = meta.topics[name].partitions
        min_isr = future.result()["min.insync.replicas"].value
        if len(parts) < 3 or min_isr != "2" or any(
            p.leader < 0 or len(p.replicas) != 3 or len(p.isrs) != 3 for p in parts.values()
        ):
            raise RuntimeError(f"{name}: require >=3 partitions, RF=3, all replicas in sync, min ISR=2")
        print(f"{name}: {len(parts)} partitions, RF=3, ISR=3, min ISR={min_isr}")


if __name__ == "__main__":
    deadline = time.monotonic() + 120
    while True:
        try:
            initialize()
            break
        except (KafkaException, RuntimeError, KeyError) as exc:
            if time.monotonic() >= deadline:
                raise
            print(f"Topic initialization retry: {exc}")
            time.sleep(3)
