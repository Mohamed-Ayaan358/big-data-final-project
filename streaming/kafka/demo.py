"""Send two sample market quotes to Kafka and read them back."""

import argparse
import json
from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic


def sample_quotes():
    timestamp = datetime.now(timezone.utc).isoformat()
    common_fields = {
        "outcome": "YES",
        "exchange_timestamp": timestamp,
        "ingested_at": timestamp,
    }
    return [
        {
            **common_fields,
            "exchange": "kalshi",
            "contract_id": "DEMO-KALSHI",
            "best_bid": "0.48",
            "best_ask": "0.50",
        },
        {
            **common_fields,
            "exchange": "polymarket",
            "contract_id": "DEMO-POLYMARKET",
            "best_bid": "0.51",
            "best_ask": "0.53",
        },
    ]


def create_topic(broker, topic):
    admin = AdminClient({"bootstrap.servers": broker})
    topics = admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=10)
    topics[topic].result()


def publish_quotes(broker, topic, quotes):
    producer = Producer({
        "bootstrap.servers": broker,
        "enable.idempotence": True,
        "message.timeout.ms": 10000,
    })
    delivery_errors = []

    def report_delivery(error, message):
        if error:
            delivery_errors.append(str(error))
            return
        print(f"Published {message.topic()} offset={message.offset()}")

    for quote in quotes:
        key = f"{quote['exchange']}:{quote['contract_id']}:{quote['outcome']}"
        producer.produce(topic, key=key, value=json.dumps(quote), on_delivery=report_delivery)

    pending = producer.flush(12)
    if pending or delivery_errors:
        raise RuntimeError(f"Kafka delivery failed: {pending} pending, {delivery_errors}")


def read_quotes(broker, topic, count):
    consumer = Consumer({
        "bootstrap.servers": broker,
        "group.id": topic,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    quotes = []
    try:
        consumer.subscribe([topic])
        deadline = monotonic() + 15
        while len(quotes) < count and monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())

            quote_json = message.value().decode("utf-8")
            quotes.append(json.loads(quote_json))
            print(f"Read offset={message.offset()} {quote_json}")
    finally:
        consumer.close()

    return quotes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="127.0.0.1:9092")
    args = parser.parse_args()

    # Give each run an empty topic so it only reads its own quotes.
    topic = f"market-quotes-demo-{uuid4().hex[:12]}"
    quotes = sample_quotes()

    create_topic(args.broker, topic)
    publish_quotes(args.broker, topic, quotes)
    replayed_quotes = read_quotes(args.broker, topic, len(quotes))

    if replayed_quotes != quotes:
        raise RuntimeError(f"Expected {quotes!r}, but replayed {replayed_quotes!r}")
    print("PASS: Kafka acknowledged both quotes and a fresh consumer replayed them.")


if __name__ == "__main__":
    main()
