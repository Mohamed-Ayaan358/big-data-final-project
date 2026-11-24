"""Publish quote snapshots or consume them into a JSON Lines file."""

import argparse
import json
import time
from datetime import datetime
from pathlib import Path


def json_value(value):
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def publish_quotes(broker, topic, quotes):
    from confluent_kafka import Producer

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

    for quote in quotes:
        record = {**quote, "outcome": "YES", "schema_version": 1}
        key = f"{record['exchange']}:{record['contract_id']}:YES"
        producer.produce(
            topic,
            key=key,
            value=json.dumps(record, default=json_value),
            on_delivery=delivered,
        )
        producer.poll(0)
    pending = producer.flush(12)
    if pending or errors:
        raise RuntimeError(f"Kafka delivery failed: {pending} pending; {errors}")
    print(f"Kafka acknowledged {len(quotes)} quotes on {topic}")


def consume_quotes(broker, topic, group, output, idle_seconds):
    from confluent_kafka import Consumer, KafkaException

    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    deadline = time.monotonic() + idle_seconds
    try:
        consumer.subscribe([topic])
        with output.open("a", encoding="utf-8") as destination:
            while time.monotonic() < deadline:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                record = json.loads(message.value())
                destination.write(json.dumps(record) + "\n")
                destination.flush()
                consumer.commit(message=message, asynchronous=False)
                count += 1
                deadline = time.monotonic() + idle_seconds
    finally:
        consumer.close()
    print(f"Saved {count} Kafka quotes to {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="localhost:9092")
    parser.add_argument("--topic", default="contract-quotes")
    parser.add_argument("--group", default="cleanup-quote-history")
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(__file__).resolve().parent / "data/kafka-quotes.jsonl",
    )
    parser.add_argument("--idle-seconds", type=float, default=15)
    args = parser.parse_args()
    if args.idle_seconds <= 0:
        parser.error("--idle-seconds must be positive")
    consume_quotes(args.broker, args.topic, args.group, args.output, args.idle_seconds)


if __name__ == "__main__":
    main()
