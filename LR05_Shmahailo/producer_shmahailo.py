"""Real Kafka producer with metrics. Offline/maintenance do not send telemetry."""
import json
import os
import random
import time
from pathlib import Path

from confluent_kafka import Producer
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from solar_model import ONLINE, SCENARIOS, STATIONS, event_types, frame, kyiv_hour, make_sites

TOPIC = "solar-telemetry-shmahailo-lr05"
SENT = Counter("energy_messages_sent", "Kafka broker delivery results", ["station", "status", "kind"])
DELIVERY = Histogram("solar_kafka_delivery_seconds", "Kafka delivery ACK latency")
BROKER = Gauge("solar_kafka_broker_up", "Successful broker metadata request")
PARTITIONS = Gauge("solar_kafka_topic_partitions", "Topic partition count")
EVENTS = Counter("solar_events", "Generated central simulator status events", ["station", "event_type"])
SCENARIO = Gauge("solar_scenario_active", "Selected scenario (one-hot)", ["scenario"])
HOUR = Gauge("solar_simulation_hour", "Model hour in Kyiv (demo clock or real local hour)")
CLOCK = Gauge("solar_demo_clock", "1 for daytime demo; 0 for actual Kyiv time")
TICKS = Counter("solar_frames", "Completed generator frames")
METRICS = {
    "power_mw": Gauge("energy_power_mw", "Simulated physical generation MW", ["station"]),
    "expected_mw": Gauge("solar_expected_power_mw", "Capacity times measured irradiation MW", ["station"]),
    "temperature_c": Gauge("solar_temperature_c", "Simulated panel temperature C", ["station"]),
    "irradiance_w_m2": Gauge("solar_irradiance_w_m2", "Irradiation W/m2", ["station"]),
    "efficiency_pct": Gauge("solar_efficiency_percent", "Panel efficiency percent", ["station"]),
    "voltage_kv": Gauge("energy_voltage_kv", "Simulated grid voltage kV", ["station"]),
    "frequency_hz": Gauge("energy_frequency_hz", "Simulated grid frequency Hz", ["station"]),
    "capacity_mw": Gauge("solar_capacity_mw", "Nominal capacity MW", ["station"]),
    "status": Gauge("solar_station_status", "0 offline, 1 online, 2 maintenance", ["station"]),
}


def read_scenario(previous):
    try:
        scenario = json.loads(Path("control/scenario.json").read_text(encoding="utf-8-sig"))["scenario"]
        return scenario if scenario in SCENARIOS else previous
    except (OSError, ValueError, KeyError):
        return previous


def main():
    start_http_server(8000)
    producer = Producer({"bootstrap.servers": "kafka:29092", "client.id": "producer-shmahailo-lr05",
                         "enable.idempotence": True, "message.timeout.ms": 8000, "linger.ms": 5})
    rng = random.Random(2026)
    sites = make_sites()
    previous = {}
    scenario = "normal"
    started = time.monotonic()
    demo = os.getenv("SOLAR_CLOCK", "demo") == "demo"
    CLOCK.set(int(demo))
    interval = float(os.getenv("TELEMETRY_INTERVAL", "10"))
    for s in STATIONS:
        for kind in ("telemetry", "event"):
            for status in ("success", "error"):
                SENT.labels(s, status, kind)
        for event_type in ("disconnect", "recovery", "maintenance", "overheating", "zero_production"):
            EVENTS.labels(s, event_type)
    print(f"START 50 stations | interval={interval}s | demo_clock={demo}", flush=True)

    def send(record):
        t = time.monotonic()
        def callback(error, message):
            SENT.labels(record["station"], "error" if error else "success", record["kind"]).inc()
            if error is None:
                DELIVERY.observe(time.monotonic() - t)
            else:
                print(f"Delivery error: {error}", flush=True)
        try:
            producer.produce(TOPIC, key=record["station"], value=json.dumps(record).encode(), on_delivery=callback)
        except Exception as exc:
            SENT.labels(record["station"], "error", record["kind"]).inc()
            print(f"Produce error: {exc}", flush=True)
        producer.poll(0)

    while True:
        cycle_start = time.monotonic()
        scenario = read_scenario(scenario)
        for mode in SCENARIOS:
            SCENARIO.labels(mode).set(int(mode == scenario))
        now = time.time()
        hour = (12 + (cycle_start - started) / 3600) % 24 if demo else kyiv_hour(now)
        HOUR.set(hour)
        rows = frame(sites, rng, hour, scenario, int(now * 1000))
        for row in rows:
            station = row["station"]
            for field, metric in METRICS.items():
                metric.labels(station).set(row[field])
            for event_type in event_types(previous.get(station), row):
                EVENTS.labels(station, event_type).inc()
                send({"kind": "event", "station": station, "sample_ms": row["sample_ms"],
                      "event_type": event_type, "status": row["status"], "scenario": scenario})
            if row["status"] == ONLINE:
                send(row)
            previous[station] = row
        pending = producer.flush(timeout=9)
        try:
            metadata = producer.list_topics(TOPIC, timeout=3)
            topic = metadata.topics[TOPIC]
            if topic.error:
                raise RuntimeError(topic.error)
            BROKER.set(1)
            PARTITIONS.set(len(topic.partitions))
        except Exception as exc:
            BROKER.set(0)
            print(f"Broker probe error: {exc}", flush=True)
        TICKS.inc()
        online = sum(row["status"] == ONLINE for row in rows)
        print(f"scenario={scenario} hour={hour:.3f} online={online}/50 "
              f"generation={sum(row['power_mw'] for row in rows):.3f} MW pending_acks={pending}", flush=True)
        time.sleep(max(0, interval - (time.monotonic() - cycle_start)))


if __name__ == "__main__":
    main()
