"""Measure Kafka producer performance for solar IoT, variant 1C."""

import argparse
import csv
import math
import resource
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from statistics import mean

from solar_data import encode_256, generate_records

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"


@dataclass(frozen=True)
class Case:
    phase: str
    topic: str
    batch_size: int
    linger_ms: int
    compression: str
    partitions: int
    count: int
    target: int
    repeat: int = 1


def build_cases():
    cases = [
        Case("batch_linger", "solar-batch-test-shmahailo", batch, linger,
             "none", 3, 10000, 1000)
        for batch in (16384, 65536, 262144)
        for linger in (0, 10, 50)
    ]
    cases += [
        Case("compression", f"solar-comp-{codec}-shmahailo", 65536, 50,
             codec, 3, 5000, 1000)
        for codec in ("none", "snappy", "lz4", "zstd", "gzip")
    ]
    cases += [
        Case("batch_unlimited", "solar-batch-test-shmahailo", batch, linger,
             "none", 3, 10000, -1, repeat)
        for repeat in (1, 2, 3)
        for batch, linger in ((16384, 0), (65536, 10), (262144, 50))
    ]
    cases += [
        Case("partition_scaling", f"solar-part-{partitions}-shmahailo", 65536,
             10, "none", partitions, 10000, -1, repeat)
        for repeat in (1, 2, 3)
        for partitions in (3, 6, 12)
    ]
    return cases


def percentile(values, p):
    if not values:
        raise ValueError("No observations")
    ordered = sorted(values)
    position = (len(ordered) - 1) * p / 100
    lower = math.floor(position)
    upper = math.ceil(position)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def run_case(case, payloads, bootstrap):
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": bootstrap,
        "client.id": f"benchmark-producer-shmahailo-{case.phase}",
        "acks": "all",
        "enable.idempotence": True,
        "partitioner": "murmur2_random",
        "batch.size": case.batch_size,
        "linger.ms": case.linger_ms,
        "compression.type": case.compression,
        "queue.buffering.max.kbytes": 32768,
        "max.in.flight.requests.per.connection": 5,
        "delivery.timeout.ms": 30000,
    })
    metadata = producer.list_topics(timeout=10)
    topic = metadata.topics.get(case.topic)
    if topic is None or topic.error is not None:
        raise RuntimeError(f"Topic unavailable: {case.topic}")
    if len(topic.partitions) != case.partitions:
        raise RuntimeError(f"Unexpected partition count: {case.topic}")

    latencies = []
    errors = []
    distribution = Counter()

    def on_delivery(error, msg):
        if error is not None:
            errors.append(str(error))
            return
        latencies.append(msg.latency() * 1000)
        distribution[msg.partition()] += 1

    cpu_start = time.process_time()
    start = time.perf_counter()
    for i, (key, payload) in enumerate(payloads[:case.count]):
        if case.target > 0:
            due = start + i / case.target
            remaining = due - time.perf_counter()
            if remaining > 0:
                time.sleep(remaining)
        deadline = time.monotonic() + 30
        while True:
            try:
                producer.produce(case.topic, key=key, value=payload,
                                 on_delivery=on_delivery)
                break
            except BufferError:
                if time.monotonic() >= deadline:
                    raise RuntimeError("Producer queue is full")
                producer.poll(0.01)
        producer.poll(0)

    pending = producer.flush(40)
    elapsed = time.perf_counter() - start
    cpu_seconds = time.process_time() - cpu_start
    if errors or pending or len(latencies) != case.count:
        raise RuntimeError(f"Incomplete case {case}: "
                           f"ACK={len(latencies)}, pending={pending}, errors={errors[:3]}")

    return {
        "phase": case.phase,
        "topic": case.topic,
        "repeat": case.repeat,
        "batch_size": case.batch_size,
        "linger_ms": case.linger_ms,
        "compression": case.compression,
        "partitions": case.partitions,
        "target_records_per_sec": case.target,
        "records": len(latencies),
        "payload_bytes": case.count * 256,
        "seconds": round(elapsed, 6),
        "records_per_sec": round(len(latencies) / elapsed, 3),
        "payload_mib_per_sec": round(case.count * 256 / elapsed / 1048576, 6),
        "mean_latency_ms": round(mean(latencies), 3),
        "p50_ms": round(percentile(latencies, 50), 3),
        "p95_ms": round(percentile(latencies, 95), 3),
        "p99_ms": round(percentile(latencies, 99), 3),
        "max_latency_ms": round(max(latencies), 3),
        "producer_cpu_seconds": round(cpu_seconds, 6),
        "producer_cpu_percent": round(100 * cpu_seconds / elapsed, 3),
        "process_peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "partition_distribution": ";".join(
            f"{p}:{distribution[p]}" for p in range(case.partitions)
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="kafka:29092")
    parser.add_argument("--output", type=Path, default=RESULTS / "benchmark_results.csv")
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)

    payloads = [(record["device_id"].encode("ascii"), encode_256(record))
                for record in generate_records(10000, 21)]
    cases = build_cases()
    with args.output.open("w", newline="", encoding="utf-8") as file:
        writer = None
        for i, case in enumerate(cases, 1):
            row = run_case(case, payloads, args.bootstrap)
            if writer is None:
                writer = csv.DictWriter(file, fieldnames=row.keys())
                writer.writeheader()
            writer.writerow(row)
            file.flush()
            print(f"[{i:02}/{len(cases)}] {case.phase:17} rep={case.repeat} "
                  f"batch={case.batch_size // 1024:3} KiB linger={case.linger_ms:2} ms "
                  f"codec={case.compression:6} parts={case.partitions:2} "
                  f"ACK={row['records']:5} "
                  f"rate={row['records_per_sec']:9.1f}/s "
                  f"mean={row['mean_latency_ms']:8.3f} ms "
                  f"p95={row['p95_ms']:8.3f} ms", flush=True)
            time.sleep(0.25)

    print(f"All {len(cases)} experiments completed. Results: {args.output}", flush=True)


if __name__ == "__main__":
    main()
