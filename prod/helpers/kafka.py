"""Kafka transport, JSON DataFrame conversion and durable Parquet archiving."""

import json
import os
import time
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from settings import stage_settings


def json_default(value):
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Cannot encode {type(value).__name__}")


def ensure_topics(broker, topics, partitions):
    """Check Kafka before API work and create only missing project topics."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": broker})
    try:
        metadata = admin.list_topics(timeout=5)
    except Exception as error:
        raise RuntimeError(
            f"Kafka is not reachable at {broker}. Start the broker, then retry."
        ) from error
    missing = [
        NewTopic(name, partitions, 1) for name in topics if name not in metadata.topics
    ]
    if missing:
        for future in admin.create_topics(missing).values():
            future.result()


def publish_records(broker, topic, records, key_fields):
    from confluent_kafka import Producer

    producer = Producer(
        {
            "bootstrap.servers": broker,
            "enable.idempotence": True,
            "message.timeout.ms": 15000,
        }
    )
    errors = []

    def delivered(error, message):
        if error:
            errors.append(str(error))

    count = 0
    for record in records:
        key = "|".join(str(record.get(field, "")) for field in key_fields)
        value = json.dumps(record, default=json_default)
        while True:
            try:
                producer.produce(topic, key=key, value=value, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(1)
        producer.poll(0)
        count += 1
    pending = producer.flush(20)
    if pending or errors:
        raise RuntimeError(f"Kafka delivery failed: {pending} pending; {errors}")
    print(f"Kafka acknowledged {count} records on {topic}")
    return count


def publish_frame(broker, topic, frame, key_fields):
    return publish_records(
        broker,
        topic,
        (row.asDict(recursive=True) for row in frame.toLocalIterator()),
        key_fields,
    )


def create_consumer(broker, topic, group):
    """Keep a subscription open across batches instead of repeatedly rejoining."""
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "max.poll.interval.ms": 1800000,
            "session.timeout.ms": 10000,
        }
    )
    consumer.subscribe([topic])
    return consumer


@contextmanager
def read_records(
    broker, topic, group, idle_seconds=10, max_records=10000, consumer=None
):
    """Commit after success, with a fixed collection window after assignment."""
    from confluent_kafka import KafkaException

    owns_consumer = consumer is None
    if owns_consumer:
        consumer = create_consumer(broker, topic, group)
    records, offsets = [], {}
    try:
        joining_deadline = time.monotonic() + 60
        deadline = None
        while len(records) < max_records:
            now = time.monotonic()
            if consumer.assignment() and deadline is None:
                deadline = now + idle_seconds
            if deadline is not None and now >= deadline:
                break
            if deadline is None and now >= joining_deadline:
                raise TimeoutError(f"Could not join the consumer group for {topic}")
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            record = json.loads(message.value())
            if not isinstance(record, dict):
                raise ValueError("Kafka value must be a JSON object")
            records.append(record)
            offsets[message.partition()] = message.offset() + 1
            # Keep the original deadline: steady traffic must not delay a batch.
        yield records
        if offsets:
            from confluent_kafka import TopicPartition

            consumer.commit(
                offsets=[TopicPartition(topic, p, o) for p, o in offsets.items()],
                asynchronous=False,
            )
    finally:
        if owns_consumer:
            consumer.close()


def json_dataframe(spark, records):
    """Inspect JSON records as typed Spark columns, retaining schema inference."""
    if not records:
        raise ValueError("No JSON records to convert")
    started = time.perf_counter()
    encoded = [json.dumps(record, default=json_default) for record in records]
    frame = spark.read.json(spark.sparkContext.parallelize(encoded))
    count = frame.count()
    print(
        f"JSON → DataFrame: {count} rows, {len(frame.columns)} columns, "
        f"{sum(len(value.encode()) for value in encoded)} JSON bytes, "
        f"{time.perf_counter() - started:.2f}s (conversion only)"
    )
    frame.printSchema()
    frame.show(10, truncate=80)
    return frame


def save_frame(frame, data_dir, stage):
    destination = Path(data_dir) / stage / uuid.uuid4().hex
    started = time.perf_counter()
    frame.write.mode("errorifexists").option("maxRecordsPerFile", 1000).parquet(
        str(destination)
    )
    print(f"Parquet backup: {destination} ({time.perf_counter() - started:.2f}s)")
    return destination


def archive_batch(records, output):
    """Legacy history export helper. The live saver uses LatestRecords instead."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if not records:
        return
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    rows = [
        {
            "record_type": record["record_type"],
            "recorded_at": record["recorded_at"],
            "data_json": json.dumps(record["data"], default=json_default),
        }
        for record in records
    ]
    for row in rows:
        if row["record_type"] not in {"quote", "comparison"}:
            raise ValueError("Unknown quote update type")
        if datetime.fromisoformat(row["recorded_at"]).tzinfo is None:
            raise ValueError("Update timestamps must include a timezone")
    for start in range(0, len(rows), 1000):
        batch = rows[start : start + 1000]
        destination = output / (uuid.uuid4().hex + ".parquet")
        temporary = destination.with_suffix(".tmp")
        try:
            pq.write_table(pa.Table.from_pylist(batch), temporary)
            with temporary.open("rb") as source:
                os.fsync(source.fileno())
            temporary.replace(destination)
        finally:
            temporary.unlink(missing_ok=True)
        print(f"Saved {len(batch)} records to {destination}")


def main():
    from filelock import FileLock
    from helpers.latest_records import LatestRecords

    config = stage_settings("archive")
    if config.idle_seconds <= 0 or config.max_records <= 0:
        raise ValueError("idle-seconds and max-records must be positive")
    config.output.mkdir(parents=True, exist_ok=True)
    # Two local savers must never overwrite the same current-data files.
    with FileLock(str(config.output / ".writer.lock"), timeout=0):
        latest = LatestRecords(config.data_dir)
        # Current-state mode is authoritative, including an empty first run.
        (config.output / "_SUCCESS").touch()
        consumer = create_consumer(config.broker, config.topic, config.group)
        try:
            while True:
                with read_records(
                    config.broker,
                    config.topic,
                    config.group,
                    config.idle_seconds,
                    config.max_records,
                    consumer=consumer,
                ) as records:
                    latest.update(records)
                if not config.watch:
                    break
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
