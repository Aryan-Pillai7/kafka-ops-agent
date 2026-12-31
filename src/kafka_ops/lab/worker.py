# The example producers and consumers. Each one is a separate process, started through consumers.py.

import argparse
import random
import signal
import sys
import threading
import time

from confluent_kafka import Consumer, Producer, TopicPartition

from kafka_ops import config

POISON = b"poison"
STOP = threading.Event()


def produce(kafka, topic, rate, hot, poison):
    """Send `rate` messages a second. With `hot`, 90% share one key. With `poison`, one message cannot be handled."""
    producer = Producer({"bootstrap.servers": kafka, "linger.ms": 5, "topic.metadata.refresh.interval.ms": 5000})
    body = b"x" * 200
    sent, started = 0, time.monotonic()
    while not STOP.wait(0.05):
        due = int((time.monotonic() - started) * rate)
        while sent < due:
            if poison and sent == rate * 5:
                producer.produce(topic, POISON, partition=0)
            key = "customer-1" if hot and random.random() < 0.9 else f"customer-{random.randrange(10000)}"
            try:
                producer.produce(topic, body, key=key)
            except BufferError:
                break
            sent += 1
        producer.poll(0)
    producer.flush(5)


def consume(kafka, topic, group, delay_ms):
    consumer = Consumer(
        {
            "bootstrap.servers": kafka,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.offset.store": False,
            "auto.commit.interval.ms": 1000,
            "session.timeout.ms": 6000,
            "heartbeat.interval.ms": 1500,
            "topic.metadata.refresh.interval.ms": 5000,
        }
    )
    consumer.subscribe([topic])
    try:
        while not STOP.is_set():
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                print(message.error(), file=sys.stderr, flush=True)
                continue
            if message.value() == POISON:
                # Fails on this message every time, so its partition never gets past it
                where = f"{topic}[{message.partition()}] at offset {message.offset()}"
                print(f"Cannot handle the message in {where}", file=sys.stderr, flush=True)
                here = TopicPartition(topic, message.partition(), message.offset())
                consumer.seek(here)
                consumer.pause([here])
                continue
            time.sleep(delay_ms / 1000)
            consumer.store_offsets(message)
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kafka", default=config.KAFKA)
    kinds = parser.add_subparsers(dest="kind", required=True)
    producer = kinds.add_parser("produce")
    producer.add_argument("topic")
    producer.add_argument("rate", type=int)
    producer.add_argument("--hot", action="store_true")
    producer.add_argument("--poison", action="store_true")
    consumer = kinds.add_parser("consume")
    consumer.add_argument("topic")
    consumer.add_argument("group")
    consumer.add_argument("members", type=int)
    consumer.add_argument("delay_ms", type=int)
    options = parser.parse_args()

    signal.signal(signal.SIGTERM, lambda *_: STOP.set())
    if options.kind == "produce":
        produce(options.kafka, options.topic, options.rate, options.hot, options.poison)
        return
    threads = [
        threading.Thread(target=consume, args=(options.kafka, options.topic, options.group, options.delay_ms))
        for _ in range(options.members)
    ]
    for thread in threads:
        thread.start()
    while not STOP.wait(1):
        pass
    for thread in threads:
        thread.join(8)


if __name__ == "__main__":
    main()
