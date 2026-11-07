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

    # A new topic keeps earlier demo runs out of this replay.
    run_id = uuid.uuid4().hex[:12]
    topic = f"market-quotes-demo-{run_id}"
    broker_config = {"bootstrap.servers": args.broker}
    admin = AdminClient(broker_config)
    admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=10)[topic].result()

    timestamp = datetime.now(timezone.utc).isoformat()
    quotes = [
        {
            "exchange": exchange,
            "contract_id": contract_id,
            "outcome": "YES",
            "best_bid": bid,
            "best_ask": ask,
            "exchange_timestamp": timestamp,
            "ingested_at": timestamp,
        }
        for exchange, contract_id, bid, ask in [
            ("kalshi", "DEMO-KALSHI", "0.48", "0.50"),
            ("polymarket", "DEMO-POLYMARKET", "0.51", "0.53"),
        ]
    ]

    delivery_errors = []

    def report_delivery(error, message):
        if error is not None:
            delivery_errors.append(str(error))
        else:
            print(f"Published {message.topic()} offset={message.offset()}")

    producer = Producer({**broker_config, "enable.idempotence": True, "message.timeout.ms": 10000})
    for quote in quotes:
        key = f"{quote['exchange']}:{quote['contract_id']}:{quote['outcome']}"
        producer.produce(topic, key=key, value=json.dumps(quote), on_delivery=report_delivery)
    pending = producer.flush(12)
    if pending or delivery_errors:
        raise RuntimeError(f"Kafka delivery failed: {pending} pending, {delivery_errors}")

    # A fresh consumer group starts at the beginning of this topic.
    consumer = Consumer({
        **broker_config,
        "group.id": f"demo-{run_id}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    received_quotes = []
    try:
        consumer.subscribe([topic])
        deadline = monotonic() + 15
        while len(received_quotes) < len(quotes) and monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            quote_json = message.value().decode("utf-8")
            received_quotes.append(json.loads(quote_json))
            print(f"Read offset={message.offset()} {quote_json}")
    finally:
        consumer.close()

    if received_quotes != quotes:
        raise RuntimeError(f"Expected both original quotes, got {received_quotes}")
    print("PASS: Kafka acknowledged both quotes and a fresh consumer replayed them.")


if __name__ == "__main__":
    main()
