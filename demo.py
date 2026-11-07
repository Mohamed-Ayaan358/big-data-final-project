"""Publish and replay two synthetic market quotes through a real Kafka broker."""
import argparse
import json
import uuid
from datetime import datetime, timezone
from time import monotonic

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="127.0.0.1:9092")
    args = parser.parse_args()

    run_id = uuid.uuid4().hex[:12]
    topic = f"market-quotes-demo-{run_id}"
    config = {"bootstrap.servers": args.broker}
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=10)[topic].result()

    now = datetime.now(timezone.utc).isoformat()
    quotes = [
        {
            "exchange": exchange,
            "contract_id": contract_id,
            "outcome": "YES",
            "best_bid": bid,
            "best_ask": ask,
            "exchange_timestamp": now,
            "ingested_at": now,
        }
        for exchange, contract_id, bid, ask in [
            ("kalshi", "DEMO-KALSHI", "0.48", "0.50"),
            ("polymarket", "DEMO-POLYMARKET", "0.51", "0.53"),
        ]
    ]

    errors = []

    def delivered(error, message):
        if error is not None:
            errors.append(str(error))
        else:
            print(f"Published {message.topic()} offset={message.offset()}")

    producer = Producer({**config, "enable.idempotence": True, "message.timeout.ms": 10000})
    for quote in quotes:
        key = f"{quote['exchange']}:{quote['contract_id']}:{quote['outcome']}"
        producer.produce(topic, key=key, value=json.dumps(quote), on_delivery=delivered)
    pending = producer.flush(12)
    if pending or errors:
        raise RuntimeError(f"Kafka delivery failed: {pending} pending, {errors}")

    consumer = Consumer({
        **config,
        "group.id": f"demo-{run_id}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    received = []
    try:
        consumer.subscribe([topic])
        deadline = monotonic() + 15
        while len(received) < len(quotes) and monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            received.append(json.loads(message.value()))
            print(f"Read offset={message.offset()} {message.value().decode()}")
    finally:
        consumer.close()

    if received != quotes:
        raise RuntimeError(f"Expected both original quotes, got {received}")
    print("PASS: Kafka acknowledged both quotes and a fresh consumer replayed them.")


if __name__ == "__main__":
    main()
