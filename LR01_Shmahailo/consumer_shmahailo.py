"""Read and validate the last producer run by its Kafka message header."""

import argparse
import json
import time
import uuid
from collections import Counter

from confluent_kafka import Consumer, KafkaError

from solar_data import DATA, RECORD_SIZE, decode_256


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--timeout", type=float, default=90)
    args = parser.parse_args()

    run = json.loads((DATA / "last_run.json").read_text(encoding="utf-8"))
    group = f"solar-python-group-shmahailo-{uuid.uuid4().hex[:8]}"
    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": group,
        "client.id": "consumer-shmahailo",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.partition.eof": False,
    })
    count = 0
    partitions = Counter()
    devices = set()
    seen = set()
    deadline = time.monotonic() + args.timeout
    start = time.perf_counter()

    try:
        consumer.subscribe([run["topic"]])
        while count < run["count"] and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(str(message.error()))

            headers = dict(message.headers() or [])
            if headers.get("run-id") != run["run_id"].encode("ascii"):
                continue

            payload = message.value()
            if payload is None or len(payload) != RECORD_SIZE:
                raise RuntimeError("Invalid payload size.")
            record = decode_256(payload)
            device = record["device_id"]
            if message.key() != device.encode("ascii"):
                raise RuntimeError("Message key and device_id differ.")
            identity = (device, record["timestamp"])
            if identity in seen:
                raise RuntimeError(f"Duplicate record: {identity}")
            seen.add(identity)
            count += 1
            partitions[message.partition()] += 1
            devices.add(device)
            if count <= 3:
                print(f"RECEIVED: partition={message.partition()} offset={message.offset()} "
                      f"key={device}")
                print(json.dumps(record, ensure_ascii=True, separators=(",", ":")))
    finally:
        consumer.close()

    elapsed = time.perf_counter() - start
    print(f"Consumer: consumer-shmahailo | Group: {group}")
    print(f"Received: {count}/{run['count']}")
    print(f"Unique devices: {len(devices)}")
    print(f"Partitions: {dict(sorted(partitions.items()))}")
    print(f"Elapsed including group join: {elapsed:.3f} s")
    if count != run["count"]:
        raise SystemExit("ERROR: not all messages received.")
    print("SUCCESS: all records received and validated.")


if __name__ == "__main__":
    main()
