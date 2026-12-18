"""Manual read_committed consumer: validates every final session and anomaly."""
import argparse
import csv
import json
import time
import uuid
from collections import Counter
from pathlib import Path
from solar_data import SESSIONS, ANOMALIES, INVALID, check_summary


def save_csv(path, records):
    with path.open("w", newline="", encoding="utf-8") as file:
        if records:
            writer = csv.DictWriter(file, fieldnames=list(records[0]))
            writer.writeheader()
            writer.writerows(records)


def main():
    from confluent_kafka import Consumer
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:29092")
    ap.add_argument("--timeout", type=int, default=180)
    args = ap.parse_args()
    results = Path("results")
    reference = json.loads((results / "stream_expected.json").read_text(encoding="utf-8"))
    run = reference["run_id"]
    expected = {s["session_id"]: s for s in reference["sessions"]}
    wanted_anomalies = set(reference["anomaly_keys"])
    sessions, anomalies, invalid, counts = {}, {}, [], Counter()
    consumer = Consumer({"bootstrap.servers": args.bootstrap,
                         "group.id": f"verify-shmahailo-lr04-{uuid.uuid4().hex[:8]}",
                         "client.id": "consumer-shmahailo-lr04", "auto.offset.reset": "earliest",
                         "enable.auto.commit": False, "isolation.level": "read_committed"})
    consumer.subscribe([SESSIONS, ANOMALIES, INVALID])
    start = time.monotonic()
    completion = None
    try:
        while time.monotonic() - start < args.timeout:
            msg = consumer.poll(0.5)
            if msg is not None:
                if msg.error():
                    raise RuntimeError(msg.error())
                value = json.loads(msg.value())
                if value.get("run_id") != run:
                    continue
                key = msg.key().decode()
                counts[(msg.topic(), key)] += 1
                if msg.topic() == SESSIONS:
                    if key not in expected:
                        raise AssertionError(f"unexpected session {key}")
                    check_summary(expected[key], value)
                    sessions[key] = value
                elif msg.topic() == ANOMALIES:
                    if key not in wanted_anomalies:
                        raise AssertionError(f"unexpected anomaly {key}")
                    anomalies[key] = value
                else:
                    if value.get("error") != "invalid_power":
                        raise AssertionError(f"unexpected invalid event {value}")
                    invalid.append(value)
            if len(sessions) == len(expected) and set(anomalies) == wanted_anomalies and len(invalid) >= 1:
                if completion is None:
                    completion = time.monotonic()
                # Drain a further quiet interval to detect extra committed records.
                if time.monotonic() - completion >= 5:
                    break
        duplicates = sum(n - 1 for n in counts.values() if n > 1)
        if len(sessions) != len(expected) or set(anomalies) != wanted_anomalies or len(invalid) != 1 or duplicates:
            raise AssertionError(f"sessions={len(sessions)}/{len(expected)} anomalies={len(anomalies)}/{len(wanted_anomalies)} invalid={len(invalid)} duplicates={duplicates}")
        consumer.commit(asynchronous=False)
    finally:
        consumer.close()
    ordered = [sessions[k] for k in sorted(sessions)]
    save_csv(results / "sessions.csv", ordered)
    save_csv(results / "anomalies.csv", [anomalies[k] for k in sorted(anomalies)])
    (results / "invalid_events.json").write_text(json.dumps(invalid, indent=2), encoding="utf-8")
    metrics = {"run_id": run, "sessions": len(sessions), "telemetry_aggregated": sum(s["event_count"] for s in ordered),
               "anomalies": len(anomalies), "invalid": len(invalid), "duplicates": duplicates,
               "total_energy_wh": sum(s["total_energy_wh"] for s in ordered),
               "elapsed_verification_s": time.monotonic() - start}
    (results / "stream_verification.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print("Consumer: consumer-shmahailo-lr04 | isolation.level=read_committed | manual commit")
    for session in ordered[:3]:
        print("SESSION", json.dumps(session, separators=(",", ":")))
    print(json.dumps(metrics, indent=2))
    print("SUCCESS: every final session, anomaly and invalid event verified; no duplicates in this run.")


if __name__ == "__main__":
    main()
