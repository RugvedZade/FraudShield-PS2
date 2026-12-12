"""Exercise the runtime for a selected service without creating business events."""
import os
import sys
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition

from common.connections import PROBE_TOPIC, kafka_config, producer, readiness, redis_client


def kafka_round_trip(token):
    deliveries = []
    client = producer()
    client.produce(PROBE_TOPIC, key=token, value=token, on_delivery=lambda err, msg: deliveries.append((err, msg)))
    if client.flush(18) or len(deliveries) != 1 or deliveries[0][0]:
        raise RuntimeError(f"Kafka delivery failed: {deliveries}")
    message = deliveries[0][1]
    reader = Consumer({**kafka_config(), "group.id": token, "enable.auto.commit": False})
    try:
        reader.assign([TopicPartition(PROBE_TOPIC, message.partition(), message.offset())])
        seen = reader.poll(12)
        if seen is None or seen.error() or seen.value() != token.encode() or seen.key() != token.encode():
            raise RuntimeError("Kafka readback mismatch")
        print(f"Kafka acknowledged and read back partition={message.partition()} offset={message.offset()}")
    finally:
        reader.close()


def main(role):
    print(f"{role} dependencies: {readiness()}")
    token = f"infra-probe-{uuid4()}"
    cache = redis_client()
    cache.set(token, token, ex=60)
    if cache.get(token) != token.encode():
        raise RuntimeError("Redis readback mismatch")
    if role == "simulator":
        rate = int(os.environ["EVENTS_PER_SECOND"])
        if rate <= 0:
            raise ValueError("EVENTS_PER_SECOND must be positive")
        kafka_round_trip(token)
        print(f"Configured rate={rate} events/sec")
    elif role == "reference":
        import h3
        import pyarrow
        from faker import Faker
        print(Faker("en_IN").locale(), h3.latlng_to_cell(19.07, 72.88, 7), pyarrow.__version__)
    elif role == "ml":
        import networkx
        import pandas
        import pyarrow
        import shap
        import xgboost
        print("ML runtime:", xgboost.__version__, shap.__version__, pandas.__version__,
              networkx.__version__, pyarrow.__version__)
    else:
        raise ValueError(role)


if __name__ == "__main__":
    main(sys.argv[1])
