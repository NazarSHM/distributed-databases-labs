"""Produce registry, historical telemetry, malformed sample and event-time ticks."""
import argparse
import json
import time
import uuid
from pathlib import Path
from solar_data import INPUT, DEVICES, registry, generate, expected_results, base_ms


def json_bytes(record):
    return json.dumps(record, separators=(",", ":"), allow_nan=False).encode()


def main():
    from confluent_kafka import Producer
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:29092")
    ap.add_argument("--run-id", default=uuid.uuid4().hex)
    ap.add_argument("--rate", type=float, default=0, help="Positive messages/sec limit, 0=accelerated replay")
    args = ap.parse_args()
    if args.rate < 0:
        ap.error("rate must be nonnegative")
    results = Path("results")
    results.mkdir(exist_ok=True)
    expected_path = results / "stream_expected.json"
    if expected_path.exists():
        raise SystemExit("stream_expected.json already exists. Verify existing run; do not generate twice.")
    start_ms = base_ms()
    events = list(generate(args.run_id, start_ms))
    expected = expected_results(events)
    expected.update({"run_id": args.run_id, "event_base_ms": start_ms,
                     "event_count": len(events), "invalid_count": 1})
    errors = []
    ack = 0

    def delivered(err, msg):
        nonlocal ack
        if err:
            errors.append(str(err))
        else:
            ack += 1

    producer = Producer({"bootstrap.servers": args.bootstrap, "client.id": "producer-shmahailo-lr04",
                         "enable.idempotence": True, "acks": "all", "partitioner": "murmur2_random",
                         "linger.ms": 5, "compression.type": "lz4"})

    def send(topic, key, value, timestamp=None, partition=None):
        opts = {"key": key.encode(), "value": json_bytes(value), "on_delivery": delivered}
        if timestamp is not None:
            opts["timestamp"] = timestamp
        if partition is not None:
            opts["partition"] = partition
        while True:
            try:
                producer.produce(topic, **opts)
                producer.poll(0)
                return
            except BufferError:
                producer.poll(0.1)

    for panel in registry():
        send(DEVICES, panel["device_id"], panel)
    if producer.flush(30) or errors or ack != 500:
        raise RuntimeError(f"Registry not fully delivered: {ack}, {errors[:5]}")
    print("Registry: 500/500 records delivered", flush=True)
    ack = 0
    # Persist reference BEFORE publishing telemetry; never overwrite on retry.
    expected_path.write_text(json.dumps(expected, indent=2), encoding="utf-8")
    start = time.perf_counter()
    for i, event in enumerate(events):
        if args.rate:
            remainder = start + i / args.rate - time.perf_counter()
            if remainder > 0:
                time.sleep(remainder)
        key = f"{args.run_id}|{event['device_id']}"
        send(INPUT, key, event, event["event_ms"])
    invalid = dict(events[-1], event_id="INVALID_NEGATIVE_POWER", power_w=-10)
    send(INPUT, f"{args.run_id}|{invalid['device_id']}", invalid, invalid["event_ms"])
    # Stream-time is per task. Advance it on every partition, not just one.
    # These are control records and are excluded from the output summaries.
    for partition in range(6):
        for tick, seconds in enumerate((1800, 2400)):
            timestamp = start_ms + seconds * 1000
            marker = {"run_id": args.run_id, "device_id": f"__clock_{partition}",
                      "event_id": f"tick-{partition}-{tick}", "event_ms": timestamp,
                      "power_w": 0, "marker": True}
            send(INPUT, f"{args.run_id}|{marker['device_id']}", marker, timestamp, partition)
    if producer.flush(60) or errors or ack != len(events) + 1 + 12:
        raise RuntimeError(f"Not all inputs delivered: {ack}, {errors[:5]}")
    elapsed = time.perf_counter() - start
    metrics = {"run_id": args.run_id, "telemetry_delivered": len(events), "invalid_sent": 1,
               "markers_sent": 12, "delivery_acks": ack, "elapsed_s": elapsed,
               "replay_telemetry_per_s": len(events) / elapsed, "nominal_telemetry_per_s": 500 / 30}
    (results / "producer_metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(f"Producer: producer-shmahailo-lr04 | run={args.run_id}")
    print(f"Telemetry: {len(events)}/6000 | invalid: 1 | clock: 12 | ACKs: {ack}")
    print(f"Expected sessions: {len(expected['sessions'])} | expected anomalies: {len(expected['anomaly_keys'])}")
    print(f"Replay speed: {len(events)/elapsed:.2f} records/s; nominal 16.67 records/s")
    print("Expected data saved to results/stream_expected.json")


if __name__ == "__main__":
    main()
