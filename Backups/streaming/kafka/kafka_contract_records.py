"""Create Kafka topics and publish contract listings or quotes."""

import json

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


def create_topic(broker, topic):
    admin = AdminClient({"bootstrap.servers": broker})
    topics = admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=10)
    topics[topic].result()


def publish_contract_records(broker, topic, records):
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

    for record in records:
        key = f"{record['exchange']}:{record['contract_id']}:{record['outcome']}"
        producer.produce(topic, key=key, value=json.dumps(record), on_delivery=report_delivery)

    pending = producer.flush(12)
    if pending or delivery_errors:
        raise RuntimeError(f"Kafka delivery failed: {pending} pending, {delivery_errors}")
