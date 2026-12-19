"""Relay local Apache Kafka events into a Fabric Eventstream custom endpoint."""

import argparse
from datetime import datetime, timezone
from getpass import getpass
import json
import os
import time
from urllib.parse import urlparse

from confluent_kafka import Consumer, Producer, TopicPartition

from kafka_producer import DEFAULT_TOPIC


def connection_string(gui_auth):
    secret = os.getenv("FABRIC_KAFKA_CONNECTION_STRING")
    if not secret and gui_auth:
        import tkinter as tk
        from tkinter import simpledialog

        root = tk.Tk()
        root.withdraw()
        try:
            secret = simpledialog.askstring(
                "AI BlackBox Fabric connection",
                "Paste the Fabric Kafka SAS connection string", show="*", parent=root,
            )
        finally:
            root.destroy()
    if not secret and not gui_auth:
        secret = getpass("Fabric Kafka SAS connection string: ")
    if not secret:
        raise SystemExit("Fabric connection string is required")
    return secret.strip()


def fabric_producer(secret, topic):
    fields = dict(field.split("=", 1) for field in secret.split(";") if "=" in field)
    namespace = urlparse(fields.get("Endpoint", "")).hostname
    topic = topic or fields.get("EntityPath")
    if not namespace or not topic or not fields.get("SharedAccessKey"):
        raise SystemExit("Use the Fabric Kafka connection string and, if needed, --fabric-topic")
    if fields.get("EntityPath") and fields["EntityPath"] != topic:
        raise SystemExit("Fabric topic differs from the connection string EntityPath")
    producer = Producer({
        "bootstrap.servers": f"{namespace}:9093",
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": secret,
        "client.id": "ai-blackbox-fabric-bridge",
        "acks": "all",
        "socket.keepalive.enable": True,
        "metadata.max.age.ms": 180000,
        "request.timeout.ms": 60000,
        "message.timeout.ms": 90000,
        "enable.idempotence": True,
        "partitioner": "murmur2_random",
    })
    return producer, topic


def forward_batch(consumer, producer, fabric_topic, messages):
    delivered = 0
    errors = []

    def on_delivery(error, message):
        nonlocal delivered
        if error is None:
            delivered += 1
        else:
            errors.append(str(error))

    next_offsets = {}
    for message in messages:
        event = json.loads(message.value())
        if event["session_id"] != message.key().decode("utf-8"):
            raise ValueError("Kafka key does not match the event session")
        event.update({
            "kafka_source_topic": message.topic(),
            "kafka_source_partition": message.partition(),
            "kafka_source_offset": message.offset(),
            "fabric_forwarded_at_utc": datetime.now(timezone.utc).isoformat(),
        })
        producer.produce(
            fabric_topic,
            key=message.key(),
            value=json.dumps(event, allow_nan=False, separators=(",", ":")).encode("utf-8"),
            on_delivery=on_delivery,
        )
        producer.poll(0)
        next_offsets[(message.topic(), message.partition())] = message.offset() + 1

    # The destination must acknowledge every record before we advance the
    # source consumer group. A crash between delivery and commit can replay a
    # batch; its stable event IDs are retained for Silver deduplication.
    outstanding = producer.flush(100)
    if errors or outstanding or delivered != len(messages):
        raise RuntimeError(f"Fabric delivery incomplete: {delivered}/{len(messages)}; {errors[:3]}")

    committed = consumer.commit(
        offsets=[TopicPartition(topic, partition, offset)
                 for (topic, partition), offset in next_offsets.items()],
        asynchronous=False,
    )
    for partition in committed:
        if partition.error is not None:
            raise RuntimeError(f"Local Kafka commit failed: {partition.error}")
    return delivered


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", DEFAULT_TOPIC))
    parser.add_argument("--group", default="ai-blackbox-fabric-v1")
    parser.add_argument("--fabric-topic", default=os.getenv("FABRIC_KAFKA_TOPIC"))
    parser.add_argument("--gui-auth", action="store_true", help="Open a masked local credential dialog")
    parser.add_argument("--max-messages", type=int, help="Stop after this many forwarded records")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--idle-timeout", type=float, default=20)
    args = parser.parse_args()
    if args.batch_size < 1 or args.batch_size > 1000 or args.idle_timeout <= 0:
        parser.error("Batch size must be 1–1000 and idle timeout must be positive")
    if args.max_messages is not None and args.max_messages < 1:
        parser.error("Message limit must be positive")

    producer, fabric_topic = fabric_producer(connection_string(args.gui_auth), args.fabric_topic)
    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    total = 0
    batch = []
    last_message = time.monotonic()
    started = last_message
    try:
        consumer.subscribe([args.topic])
        while args.max_messages is None or total + len(batch) < args.max_messages:
            message = consumer.poll(1.0)
            if message is not None:
                if message.error():
                    raise RuntimeError(str(message.error()))
                batch.append(message)
                last_message = time.monotonic()
            if len(batch) >= args.batch_size or (message is None and batch):
                total += forward_batch(consumer, producer, fabric_topic, batch)
                print(f"Fabric acknowledged and local Kafka committed {total:,} records", flush=True)
                batch.clear()
                last_message = time.monotonic()
            if not batch and time.monotonic() - last_message >= args.idle_timeout:
                break

        if batch:
            total += forward_batch(consumer, producer, fabric_topic, batch)
        print(json.dumps({
            "local_topic": args.topic,
            "group": args.group,
            "forwarded_and_committed": total,
            "elapsed_seconds": round(time.monotonic() - started, 2),
        }, indent=2))
        if args.max_messages is not None and total != args.max_messages:
            raise SystemExit(f"Expected {args.max_messages} records, forwarded {total}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
