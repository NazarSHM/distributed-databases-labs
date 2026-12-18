"""Publish the generated solar dataset and verify delivery acknowledgements."""

import argparse
import json
import time
import uuid
from pathlib import Path
from statistics import mean

from confluent_kafka import Producer

from solar_data import DATA, RECORD_SIZE

TOPIC = "solar-main-shmahailo"
RUN_FILE = DATA / "last_run.json"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--data", type=Path, default=DATA / "solar_256.jsonl")
    args = parser.parse_args()

    payloads = args.data.read_bytes().splitlines()
    if not payloads or any(len(payload) != RECORD_SIZE for payload in payloads):
        raise SystemExit("Generate the dataset first; each Kafka value must be 256 bytes.")

    run_id = uuid.uuid4().hex
    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "client.id": "producer-shmahailo",
        "acks": "all",
        "enable.idempotence": True,
        "batch.size": 65536,
        "linger.ms": 10,
        "compression.type": "none",
        "delivery.timeout.ms": 30000,
    })

    metadata = producer.list_topics(timeout=10)
    if args.topic not in metadata.topics:
        raise SystemExit(f"Topic does not exist: {args.topic}")

    latencies = []
    errors = []

    def on_delivery(error, message):
        if error is not None:
            errors.append(str(error))
        else:
            latencies.append(message.latency() * 1000)
            if len(latencies) <= 3:
                print(f"ACK: {message.topic()} partition={message.partition()} "
                      f"offset={message.offset()} key={message.key().decode('ascii')}")

    start = time.perf_counter()
    for payload in payloads:
        key = json.loads(payload)["device_id"].encode("ascii")
        deadline = time.monotonic() + 30
        while True:
            try:
                producer.produce(
                    args.topic,
                    key=key,
                    value=payload,
                    headers=[("run-id", run_id.encode("ascii"))],
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                if time.monotonic() >= deadline:
                    raise RuntimeError("Producer queue remained full for 30 seconds.")
                producer.poll(0.1)
        producer.poll(0)

    pending = producer.flush(40)
    elapsed = time.perf_counter() - start
    if errors or pending or len(latencies) != len(payloads):
        raise SystemExit(f"Delivery incomplete: ACK={len(latencies)}, "
                         f"failed={len(errors)}, pending={pending}; {errors[:3]}")

    DATA.mkdir(parents=True, exist_ok=True)
    RUN_FILE.write_text(
        json.dumps({"run_id": run_id, "topic": args.topic, "count": len(payloads)}, indent=2),
        encoding="utf-8",
    )
    print(f"Producer: producer-shmahailo | Topic: {args.topic}")
    print(f"Delivered: {len(latencies)}/{len(payloads)}")
    print(f"Payload bytes: {len(payloads) * RECORD_SIZE}")
    print(f"Elapsed: {elapsed:.3f} s")
    print(f"Throughput (smoke test): {len(latencies) / elapsed:.2f} records/s")
    print(f"Mean delivery latency: {mean(latencies):.3f} ms")
    print(f"Run ID: {run_id}")


if __name__ == "__main__":
    main()
