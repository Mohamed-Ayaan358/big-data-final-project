"""Pass one event's matched contract pairs from contracts.py to quotes.py."""

import json
import time
from contextlib import contextmanager


def publish_matches(broker, topic, event_key, matches):
    from confluent_kafka import Producer
    from kafka_quotes import json_value

    # One message is a complete selection, including an empty selection.
    batch = {"schema_version": 1, "event_key": event_key, "matches": matches}
    value = json.dumps(batch, default=json_value).encode("utf-8")
    if len(value) > 900_000:
        raise ValueError(
            "Match batch exceeds 900 KB; split the event selection before publishing"
        )
    producer = Producer(
        {
            "bootstrap.servers": broker,
            "enable.idempotence": True,
            "message.timeout.ms": 10000,
        }
    )
    errors = []

    def delivered(error, message):
        if error:
            errors.append(str(error))

    producer.produce(topic, key=event_key, value=value, on_delivery=delivered)
    pending = producer.flush(12)
    if pending or errors:
        raise RuntimeError(f"Match delivery failed: {pending} pending; {errors}")
    print(f"Kafka acknowledged {len(matches)} matched pairs on {topic}")


@contextmanager
def receive_matches(broker, topic, group, timeout):
    """Commit only after the caller successfully saves the quote results."""
    from confluent_kafka import Consumer, KafkaException

    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    try:
        consumer.subscribe([topic])
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            message = consumer.poll(min(1, max(0, deadline - time.monotonic())))
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            batch = json.loads(message.value())
            if batch.get("schema_version") != 1 or not isinstance(
                batch.get("matches"), list
            ):
                raise ValueError("Unsupported matched-contract batch")
            for match in batch["matches"]:
                for field in (
                    "match_id",
                    "kalshi_contract_id",
                    "polymarket_contract_id",
                    "cosine_similarity",
                ):
                    if match.get(field) is None:
                        raise ValueError(f"Match missing {field}")
            yield batch
            consumer.commit(message=message, asynchronous=False)
            return
        raise TimeoutError(f"No match batch received from {topic} in {timeout} seconds")
    finally:
        consumer.close()
