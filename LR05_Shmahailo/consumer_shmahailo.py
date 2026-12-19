"""Kafka → Cassandra, commit offsets only after successful idempotent CQL upsert."""
import json
import time

from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy
from confluent_kafka import Consumer, KafkaError
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from solar_model import STATIONS

TOPIC = "solar-telemetry-shmahailo-lr05"
GROUP = "solar-consumer-group-shmahailo-lr05"
RECEIVED = Counter("solar_consumer_records", "Successfully persisted and committed Kafka records", ["kind"])
ERRORS = Counter("solar_consumer_errors", "Consumer processing errors")
WRITES = Counter("solar_cassandra_writes", "Actual CQL upsert outcomes", ["kind", "status"])
LATENCY = Histogram("solar_cassandra_write_seconds", "Actual CQL client latency",
                    buckets=(.001,.002,.005,.01,.025,.05,.1,.25,.5,1,2.5,5))
UP = Gauge("solar_cassandra_up", "Successful Cassandra CQL probe")
LAG = Gauge("solar_kafka_consumer_lag", "High watermark minus committed offset", ["partition"])
LAG_OK = Gauge("solar_kafka_lag_probe_up", "Successful Kafka lag query")
LAST = Gauge("solar_station_last_seen_timestamp_seconds", "Last persisted telemetry timestamp", ["station"])
PERSISTED_EVENTS = Counter("solar_persisted_events", "Persisted event records", ["event_type"])


def main():
    start_http_server(8001)
    for kind in ("telemetry", "event"):
        RECEIVED.labels(kind)
        for status in ("success", "error"):
            WRITES.labels(kind, status)
    for event_type in ("disconnect", "recovery", "maintenance", "overheating", "zero_production"):
        PERSISTED_EVENTS.labels(event_type)
    profile = ExecutionProfile(load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1"),
                               request_timeout=15)
    cluster = Cluster(["cassandra"], execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    db = cluster.connect("solar_lr05_shmahailo")
    telemetry = db.prepare("""INSERT INTO telemetry_by_station
        (station,sample_ms,capacity_mw,power_mw,expected_mw,temperature_c,irradiance_w_m2,
         efficiency_pct,voltage_kv,frequency_hz,cloud_fraction,simulation_hour,scenario)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""")
    events = db.prepare("""INSERT INTO events_by_station
        (station,sample_ms,event_type,status,scenario) VALUES (?,?,?,?,?)""")
    last_query = db.prepare("SELECT sample_ms FROM telemetry_by_station WHERE station=? LIMIT 1")
    last_seen = {}
    for station in STATIONS:
        row = db.execute(last_query, [station]).one()
        last_seen[station] = row.sample_ms / 1000 if row else 0.0
        LAST.labels(station).set(last_seen[station])
    fields = ("station","sample_ms","capacity_mw","power_mw","expected_mw","temperature_c",
              "irradiance_w_m2","efficiency_pct","voltage_kv","frequency_hz","cloud_fraction",
              "simulation_hour","scenario")
    consumer = Consumer({"bootstrap.servers":"kafka:29092", "group.id":GROUP,
                         "client.id":"consumer-shmahailo-lr05","auto.offset.reset":"earliest",
                         "enable.auto.commit":False,"enable.auto.offset.store":False})
    consumer.subscribe([TOPIC])
    print(f"START Cassandra sink | group={GROUP}", flush=True)
    total = 0
    last_probe = 0
    try:
        while True:
            msg = consumer.poll(1)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        ERRORS.inc()
                        print(f"Kafka poll error: {msg.error()}", flush=True)
                else:
                    record = json.loads(msg.value())
                    kind = record["kind"]
                    try:
                        with LATENCY.time():
                            if kind == "telemetry":
                                db.execute(telemetry, [record[key] for key in fields])
                                station = record["station"]
                                last_seen[station] = max(last_seen[station], record["sample_ms"]/1000)
                                LAST.labels(station).set(last_seen[station])
                            elif kind == "event":
                                db.execute(events, [record[key] for key in
                                    ("station","sample_ms","event_type","status","scenario")])
                            else:
                                raise ValueError(f"Unexpected record kind {kind}")
                        WRITES.labels(kind, "success").inc()
                    except Exception:
                        WRITES.labels(kind, "error").inc()
                        UP.set(0)
                        ERRORS.inc()
                        raise
                    # A failed commit exits, allowing restart/replay of the same stable primary key.
                    offsets = consumer.commit(message=msg, asynchronous=False)
                    if any(p.error is not None for p in offsets):
                        raise RuntimeError(f"Commit failed: {offsets}")
                    RECEIVED.labels(kind).inc()
                    if kind == "event":
                        PERSISTED_EVENTS.labels(record["event_type"]).inc()
                    total += 1
                    if total % 100 == 0:
                        print(f"persisted+committed={total}", flush=True)
            if time.monotonic() - last_probe >= 10:
                last_probe = time.monotonic()
                try:
                    db.execute("SELECT release_version FROM system.local").one()
                    UP.set(1)
                except Exception as exc:
                    UP.set(0)
                    print(f"Cassandra probe failed: {exc}", flush=True)
                try:
                    assigned = consumer.assignment()
                    if assigned:
                        committed = consumer.committed(assigned, timeout=3)
                        for part in committed:
                            low, high = consumer.get_watermark_offsets(part, timeout=3)
                            offset = part.offset if part.offset >= 0 else low
                            LAG.labels(str(part.partition)).set(max(0, high-offset))
                        LAG_OK.set(1)
                    else:
                        LAG_OK.set(0)
                except Exception as exc:
                    LAG_OK.set(0)
                    print(f"Kafka lag probe failed: {exc}", flush=True)
    finally:
        consumer.close()
        cluster.shutdown()


if __name__ == "__main__":
    main()
