"""Host-side health checks, standard library only."""
import json
import time
from urllib.parse import urlencode
from urllib.request import urlopen

PROM = "http://127.0.0.1:9090"
GRAFANA = "http://127.0.0.1:3000"


def get(url):
    with urlopen(url, timeout=10) as response:
        return json.load(response)


def query(expr):
    payload = get(PROM + "/api/v1/query?" + urlencode({"query":expr}))
    if payload["status"] != "success":
        raise RuntimeError(payload)
    return payload["data"]["result"]


def number(expr):
    result = query(expr)
    return float(result[0]["value"][1]) if len(result) == 1 else None


def ready():
    targets = get(PROM + "/api/v1/targets")["data"]["activeTargets"]
    assert {t["labels"]["job"] for t in targets} == {"prometheus","energy-producer","energy-consumer"}, targets
    assert all(t["health"] == "up" for t in targets), targets
    values = {expr:number(expr) for expr in [
        "count(solar_station_status)", "count(solar_station_last_seen_timestamp_seconds > 0)",
        "solar_kafka_broker_up", "solar_kafka_topic_partitions", "solar_cassandra_up",
        "solar_kafka_lag_probe_up"]}
    assert values["count(solar_station_status)"] == 50, values
    assert values["count(solar_station_last_seen_timestamp_seconds > 0)"] == 50, values
    assert values["solar_kafka_broker_up"] == values["solar_cassandra_up"] == values["solar_kafka_lag_probe_up"] == 1, values
    assert values["solar_kafka_topic_partitions"] == 6, values
    health = get(GRAFANA + "/api/health")
    assert health["database"] == "ok", health
    return {"targets":[{"job":t["labels"]["job"],"health":t["health"]} for t in targets],
            "metrics":values,"grafana":health}


if __name__ == "__main__":
    deadline = time.monotonic() + 180
    while True:
        try:
            print(json.dumps(ready(), indent=2))
            print("SUCCESS: 50 stations, Kafka, Cassandra, Prometheus, Grafana and both exporters verified.")
            break
        except Exception as exc:
            if time.monotonic() > deadline:
                raise RuntimeError("Stack not ready within 180 seconds") from exc
            print("Waiting for metrics and telemetry:", str(exc)[:180], flush=True)
            time.sleep(10)
