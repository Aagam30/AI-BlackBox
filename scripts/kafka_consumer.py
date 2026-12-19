"""Consume Kafka events into a small local audit store, with manual commits."""

import argparse
import json
import os
from pathlib import Path
import sqlite3
import time

from confluent_kafka import Consumer, TopicPartition

from kafka_producer import DEFAULT_TOPIC, ROOT


def persist_batch(connection, consumer, batch):
    # Commit to disk first. A redelivery after a crash is safe because the
    # Kafka record address is the primary key. Replayed application events
    # with new offsets still remain in the audit store for later deduplication.
    with connection:
        connection.executemany("""
            INSERT INTO records (topic, partition_id, offset_id, message_key, payload)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (topic, partition_id, offset_id) DO NOTHING
        """, batch)

    next_offsets = {}
    for topic, partition, offset, _, _ in batch:
        next_offsets[(topic, partition)] = offset + 1
    committed = consumer.commit(
        offsets=[TopicPartition(topic, partition, offset)
                 for (topic, partition), offset in next_offsets.items()],
        asynchronous=False,
    )
    for partition in committed:
        if partition.error is not None:
            raise RuntimeError(f"Offset commit failed: {partition.error}")
    batch.clear()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", DEFAULT_TOPIC))
    parser.add_argument("--group", default="ai-blackbox-audit-v1")
    parser.add_argument("--output", type=Path, default=ROOT / "data/processed/kafka/audit.sqlite")
    parser.add_argument("--max-messages", type=int, help="Number of messages to process before exiting")
    parser.add_argument("--idle-timeout", type=float, default=15)
    args = parser.parse_args()
    if args.idle_timeout <= 0 or (args.max_messages is not None and args.max_messages < 1):
        parser.error("Message limit and idle timeout must be positive")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(args.output)
    connection.execute("""CREATE TABLE IF NOT EXISTS records (
        topic TEXT NOT NULL,
        partition_id INTEGER NOT NULL,
        offset_id INTEGER NOT NULL,
        message_key TEXT NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY (topic, partition_id, offset_id)
    )""")
    connection.commit()

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    consumed = 0
    batch = []
    last_message = time.monotonic()
    try:
        consumer.subscribe([args.topic])
        while args.max_messages is None or consumed < args.max_messages:
            message = consumer.poll(1.0)
            if message is None:
                if batch:
                    persist_batch(connection, consumer, batch)
                if time.monotonic() - last_message >= args.idle_timeout:
                    break
                continue
            if message.error():
                raise RuntimeError(str(message.error()))

            key = message.key().decode("utf-8")
            payload = message.value().decode("utf-8")
            event = json.loads(payload)
            if event["session_id"] != key:
                raise ValueError(f"Unexpected key at {message.partition()}:{message.offset()}")
            batch.append((message.topic(), message.partition(), message.offset(), key, payload))
            consumed += 1
            last_message = time.monotonic()
            if consumed <= 3:
                print(f"partition={message.partition()} offset={message.offset()} event={event['event_id'][:12]}")
            if len(batch) >= 500:
                persist_batch(connection, consumer, batch)

        if batch:
            persist_batch(connection, consumer, batch)
        print(f"Consumed and committed {consumed:,} records for group {args.group}")
        print(f"Audit store: {args.output}")
        if args.max_messages is not None and consumed != args.max_messages:
            raise SystemExit(f"Expected {args.max_messages} records; broker became idle after {consumed}")
    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
