"""Hybrid Kafka experiment: 30% real-time and 70% batch solar telemetry."""

import argparse
import csv
import heapq
import json
import resource
import threading
import time
import uuid
from collections import Counter
from pathlib import Path
from statistics import mean

from solar_data import decode_256, encode_256, generate_records

TOPICS = {
    "realtime": "solar-realtime-shmahailo",
    "batch": "solar-batch-shmahailo",
}
PARTITIONS = {"realtime": 3, "batch": 6}
CONFIG = {
    "realtime": {"batch.size": 65536, "linger.ms": 0, "compression.type": "none"},
    "batch": {"batch.size": 65536, "linger.ms": 50, "compression.type": "zstd"},
}
RESULTS = Path(__file__).resolve().parent / "results"


def plan_frame(records, first_id):
    """Prioritize the three highest cloud-factor records in each 10-record frame."""
    if len(records) != 10:
        raise ValueError("A frame must include ten records.")
    ranked = sorted(range(10), key=lambda i: (-records[i]["cloud_factor"], i))
    priority_ids = set(ranked[:3])
    queue = [
        (0 if i in priority_ids else 1, first_id + i, record)
        for i, record in enumerate(records)
    ]
    heapq.heapify(queue)
    return [heapq.heappop(queue) for _ in range(10)]


def percentile(values, p):
    if not values:
        raise ValueError("No observations")
    values = sorted(values)
    position = (len(values) - 1) * p / 100
    lower = int(position)
    upper = min(lower + 1, len(values) - 1)
    return values[lower] + (values[upper] - values[lower]) * (position - lower)


class SharedState:
    def __init__(self):
        self.lock = threading.Lock()
        self.errors = []
        self.assignment = {}
        self.sent = Counter()
        self.acked = Counter()
        self.received = Counter()
        self.duplicates = Counter()
        self.worker_counts = Counter()
        self.partition_counts = {kind: Counter() for kind in TOPICS}
        self.max_inflight = Counter()
        self.seen = set()
        self.ack_latency = {kind: [] for kind in TOPICS}
        self.e2e_latency = {kind: [] for kind in TOPICS}
        self.queue_latency = {kind: [] for kind in TOPICS}
        self.expected_kind = {}


def consumer_worker(kind, worker_id, bootstrap, run_id, state, stop):
    from confluent_kafka import Consumer, KafkaError

    name = f"consumer-shmahailo-{kind}-{worker_id}"
    group = f"solar-{kind}-group-shmahailo-{run_id[:8]}"
    consumer = None
    try:
        consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "client.id": name,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 20 if kind == "realtime" else 100,
            "fetch.min.bytes": 1,
            "partition.assignment.strategy": "range",
        })

        def on_assign(_, parts):
            assigned = sorted(p.partition for p in parts)
            with state.lock:
                state.assignment[name] = assigned
            print(f"ASSIGNED {name}: {assigned}", flush=True)

        def on_revoke(_, parts):
            with state.lock:
                state.assignment[name] = []

        consumer.subscribe([TOPICS[kind]], on_assign=on_assign, on_revoke=on_revoke)
        while not stop.is_set():
            msg = consumer.poll(0.1)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(str(msg.error()))

            headers = dict(msg.headers() or [])
            if headers.get("run-id") != run_id.encode("ascii"):
                continue

            received_ns = time.monotonic_ns()
            identity = int(headers["record-id"])
            enqueued_ns = int(headers["enqueue-ns"])
            sent_ns = int(headers["sent-ns"])
            value = msg.value()
            if value is None or len(value) != 256:
                raise RuntimeError("Invalid hybrid payload size")
            record = decode_256(value)
            if msg.key() != record["device_id"].encode("ascii"):
                raise RuntimeError("Key mismatch")
            with state.lock:
                if state.expected_kind.get(identity) != kind:
                    raise RuntimeError(f"Wrong topic or unknown record {identity}")
                if identity in state.seen:
                    state.duplicates[kind] += 1
                    continue
                state.seen.add(identity)
                state.received[kind] += 1
                state.worker_counts[name] += 1
                state.partition_counts[kind][msg.partition()] += 1
                state.e2e_latency[kind].append((received_ns - enqueued_ns) / 1e6)
                state.queue_latency[kind].append((sent_ns - enqueued_ns) / 1e6)
    except Exception as exc:
        with state.lock:
            state.errors.append(f"{name}: {exc}")
    finally:
        if consumer is not None:
            consumer.close()


def wait_until_ready(state, workers, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with state.lock:
            if state.errors:
                raise RuntimeError(state.errors)
            ready = all(state.assignment.get(name) for name in workers)
            if ready:
                ready = all(
                    sorted(p for name in workers if f"-{kind}-" in name
                           for p in state.assignment[name]) == list(range(PARTITIONS[kind]))
                    for kind in TOPICS
                )
        if ready:
            return
        time.sleep(0.1)
    raise RuntimeError("Not all consumer group partitions assigned before timeout.")


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def main():
    from confluent_kafka import Producer

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="kafka:29092")
    parser.add_argument("--records", type=int, default=10000)
    parser.add_argument("--rate", type=int, default=1000)
    args = parser.parse_args()
    if args.records < 10 or args.records % 10 or args.rate < 1:
        parser.error("records must be a positive multiple of 10; rate must be positive")

    records = list(generate_records(args.records, 21))
    expected = {"realtime": args.records * 3 // 10, "batch": args.records * 7 // 10}
    run_id = uuid.uuid4().hex
    state = SharedState()
    stop = threading.Event()
    producers = {}
    workers = {}
    for kind in TOPICS:
        producers[kind] = Producer({
            "bootstrap.servers": args.bootstrap,
            "client.id": f"producer-shmahailo-{kind}",
            "acks": "all",
            "enable.idempotence": True,
            "partitioner": "murmur2_random",
            "delivery.timeout.ms": 30000,
            **CONFIG[kind],
        })
        metadata = producers[kind].list_topics(timeout=10)
        topic = metadata.topics.get(TOPICS[kind])
        if topic is None or topic.error is not None or len(topic.partitions) != PARTITIONS[kind]:
            raise RuntimeError(f"Topic missing or partition count mismatch: {TOPICS[kind]}")
        for i in (1, 2):
            name = f"consumer-shmahailo-{kind}-{i}"
            workers[name] = threading.Thread(
                target=consumer_worker, args=(kind, i, args.bootstrap, run_id, state, stop),
                name=name, daemon=True,
            )

    def callback_for(kind):
        def callback(error, msg):
            with state.lock:
                if error is not None:
                    state.errors.append(f"producer {kind}: {error}")
                else:
                    state.acked[kind] += 1
                    state.ack_latency[kind].append(msg.latency() * 1000)
        return callback

    callbacks = {kind: callback_for(kind) for kind in TOPICS}
    for thread in workers.values():
        thread.start()

    try:
        wait_until_ready(state, workers)
        with state.lock:
            initial_assignments = dict(state.assignment)

        print(f"START hybrid experiment: {expected}, target={args.rate}/s, run={run_id}", flush=True)
        cpu_start = time.process_time()
        start = time.perf_counter()
        priority_frames = 0

        for frame in range(args.records // 10):
            due = start + frame * 10 / args.rate
            delay = due - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            enqueued_ns = time.monotonic_ns()
            queue = plan_frame(records[frame * 10:frame * 10 + 10], frame * 10)
            if [entry[0] for entry in queue] == [0] * 3 + [1] * 7:
                priority_frames += 1
            for priority, identity, record in queue:
                kind = "realtime" if priority == 0 else "batch"
                key = record["device_id"].encode("ascii")
                payload = encode_256(record)
                producer = producers[kind]

                with state.lock:
                    state.expected_kind[identity] = kind
                    if state.errors:
                        raise RuntimeError(state.errors)

                deadline = time.monotonic() + 30
                while True:
                    sent_ns = time.monotonic_ns()
                    try:
                        producer.produce(
                            TOPICS[kind], key=key, value=payload,
                            headers=[
                                ("run-id", run_id.encode("ascii")),
                                ("record-id", str(identity).encode("ascii")),
                                ("enqueue-ns", str(enqueued_ns).encode("ascii")),
                                ("sent-ns", str(sent_ns).encode("ascii")),
                            ],
                            on_delivery=callbacks[kind],
                        )
                        break
                    except BufferError:
                        if time.monotonic() >= deadline:
                            raise RuntimeError("Producer queue remained full.")
                        producer.poll(0.01)

                with state.lock:
                    state.sent[kind] += 1
                    state.max_inflight[kind] = max(state.max_inflight[kind],
                                                   state.sent[kind] - state.received[kind])

                for item in producers.values():
                    item.poll(0)

        for kind, producer in producers.items():
            if producer.flush(40):
                raise RuntimeError(f"Undelivered messages for {kind}")

        producer_elapsed = time.perf_counter() - start
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            with state.lock:
                if state.errors:
                    raise RuntimeError(state.errors)
                done = all(state.received[kind] == expected[kind] for kind in TOPICS)
            if done:
                break
            time.sleep(0.02)

        total_elapsed = time.perf_counter() - start
        process_cpu_seconds = time.process_time() - cpu_start
        with state.lock:
            if (state.errors or any(state.received[k] != expected[k] or
                                   state.acked[k] != expected[k] or
                                   state.sent[k] != expected[k] or
                                   state.duplicates[k] for k in TOPICS)):
                raise RuntimeError(f"Hybrid incomplete: ACK={state.acked}, "
                                   f"received={state.received}, duplicates={state.duplicates}, "
                                   f"errors={state.errors}")

            RESULT_ROWS = []
            WORKER_ROWS = []
            for kind in TOPICS:
                cfg = CONFIG[kind]
                RESULT_ROWS.append({
                    "workload": kind,
                    "topic": TOPICS[kind],
                    "partitions": PARTITIONS[kind],
                    "batch_size": cfg["batch.size"],
                    "linger_ms": cfg["linger.ms"],
                    "compression": cfg["compression.type"],
                    "sent": state.sent[kind],
                    "acknowledged": state.acked[kind],
                    "received": state.received[kind],
                    "duplicates": state.duplicates[kind],
                    "share_pct": round(state.received[kind] / args.records * 100, 3),
                    "producer_records_per_sec": round(state.acked[kind] / producer_elapsed, 3),
                    "throughput_completed_records_per_sec": round(state.received[kind] / total_elapsed, 3),
                    "mean_ack_ms": round(mean(state.ack_latency[kind]), 3),
                    "p95_ack_ms": round(percentile(state.ack_latency[kind], 95), 3),
                    "mean_e2e_ms": round(mean(state.e2e_latency[kind]), 3),
                    "p95_e2e_ms": round(percentile(state.e2e_latency[kind], 95), 3),
                    "mean_app_queue_wait_ms": round(mean(state.queue_latency[kind]), 3),
                    "max_application_inflight": state.max_inflight[kind],
                    "partition_distribution": ";".join(
                        f"{p}:{state.partition_counts[kind][p]}" for p in range(PARTITIONS[kind])),
                })
                for i in (1, 2):
                    name = f"consumer-shmahailo-{kind}-{i}"
                    WORKER_ROWS.append({
                        "consumer": name,
                        "consumer_group": f"solar-{kind}-group-shmahailo-{run_id[:8]}",
                        "initial_partitions": ";".join(map(str, initial_assignments[name])),
                        "received": state.worker_counts[name],
                    })

            summary = {
                "run_id": run_id,
                "total_sent": args.records,
                "total_received": len(state.seen),
                "target_records_per_sec": args.rate,
                "total_elapsed_seconds": round(total_elapsed, 6),
                "producer_elapsed_seconds": round(producer_elapsed, 6),
                "aggregate_throughput_records_per_sec": round(args.records / total_elapsed, 3),
                "priority_frames": priority_frames,
                "total_frames": args.records // 10,
                "process_cpu_seconds": round(process_cpu_seconds, 6),
                "process_cpu_percent": round(process_cpu_seconds / total_elapsed * 100, 3),
                "process_peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            }
    finally:
        stop.set()
        for thread in workers.values():
            thread.join(timeout=5)

    RESULTS.mkdir(parents=True, exist_ok=True)
    write_csv(RESULTS / "hybrid_summary.csv", RESULT_ROWS)
    write_csv(RESULTS / "hybrid_workers.csv", WORKER_ROWS)
    (RESULTS / "hybrid_run.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("\nHYBRID RESULTS")
    for row in RESULT_ROWS:
        print(f"{row['workload']:8}: {row['received']}/{row['sent']} records "
              f"({row['share_pct']:.1f}%), ACK mean {row['mean_ack_ms']:.3f} ms, "
              f"E2E p95 {row['p95_e2e_ms']:.3f} ms, "
              f"max inflight {row['max_application_inflight']}")
    for row in WORKER_ROWS:
        print(f"{row['consumer']}: partitions {row['initial_partitions']}, "
              f"received {row['received']}")
    print(f"Priority order verified: {priority_frames}/{args.records // 10} frames")
    print(f"Total received: {len(state.seen)}/{args.records}")
    print(f"Aggregate throughput: {summary['aggregate_throughput_records_per_sec']:.2f} records/s")
    print("SUCCESS: 70% batch / 30% real-time, all records validated.")


if __name__ == "__main__":
    main()
