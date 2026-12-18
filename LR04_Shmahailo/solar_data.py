"""Deterministic solar telemetry and independent reference aggregation."""
import datetime as dt
import math
import random

PANEL_COUNT = 500
PERIOD_SECONDS = 30
GAP_SECONDS = 300
SEED = 4103
REGIONS = ("Kyiv", "Boryspil", "Bucha", "Fastiv", "Obukhiv")
INPUT = "solar-input-shmahailo-lr04"
DEVICES = "solar-devices-shmahailo-lr04"
SESSIONS = "solar-sessions-shmahailo-lr04"
ANOMALIES = "solar-anomalies-shmahailo-lr04"
INVALID = "solar-invalid-shmahailo-lr04"
BENCHMARK = "solar-benchmark-shmahailo-lr04"


def registry():
    return [
        {"device_id": f"SOLAR_KV_{i:03d}", "region": REGIONS[(i - 1) % 5],
         "rated_power_w": 450 + 25 * ((i - 1) % 3)}
        for i in range(1, PANEL_COUNT + 1)
    ]


def base_ms():
    # Historical replay, entirely within one UTC day; no future timestamps.
    day = dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=1)
    return int(dt.datetime.combine(day, dt.time(12), dt.timezone.utc).timestamp() * 1000)


def generate(run_id, start_ms, seed=SEED):
    """Emit event-time ordered telemetry. 6 readings in each of two sessions."""
    rng = random.Random(seed)
    devices = registry()
    for episode, offset in enumerate((0, 600)):
        for slot in range(6):
            timestamp = start_ms + (offset + slot * PERIOD_SECONDS) * 1000
            for index, panel in enumerate(devices, start=1):
                irr = round(650 + rng.uniform(-100, 250), 2)
                temp = round(28 + irr / 40 + rng.uniform(-3, 3), 2)
                eff = round(19.5 + rng.uniform(-1.3, 1.3), 2)
                # Controlled anomalies; deterministic and disjoint rules.
                if episode == 0 and slot == 1 and index % 50 == 0:
                    temp = 91.0
                if episode == 1 and slot == 2 and index % 40 == 0:
                    eff = 8.0
                power = round(panel["rated_power_w"] * irr / 1000 * eff / 20)
                if episode == 1 and slot == 4 and index % 100 == 0:
                    power = 600
                voltage = round(37.0 + rng.uniform(-2.0, 2.0), 2)
                yield {
                    "run_id": run_id, "device_id": panel["device_id"],
                    "event_id": f"{panel['device_id']}-{episode}-{slot}",
                    "event_ms": timestamp, "power_w": power,
                    "voltage_v": voltage, "current_a": round(power / voltage, 3),
                    "temperature_c": temp, "efficiency_pct": eff,
                    "irradiance_w_m2": irr,
                }


def expected_results(events):
    """Batch reference, not a Kafka Streams algorithm: split sorted timestamps."""
    grouped = {}
    panels = {p["device_id"]: p for p in registry()}
    anomalies = []
    for event in events:
        grouped.setdefault((event["run_id"], event["device_id"]), []).append(event)
        rules = []
        if event["temperature_c"] > 80:
            rules.append("OVERHEAT")
        if event["irradiance_w_m2"] >= 500 and event["efficiency_pct"] < 12:
            rules.append("LOW_EFFICIENCY")
        if event["power_w"] > panels[event["device_id"]]["rated_power_w"] * 1.1:
            rules.append("POWER_OVERRATING")
        anomalies.extend(f"{event['run_id']}|{event['device_id']}|{event['event_id']}|{r}" for r in rules)
    sessions = []
    for (run, device), data in sorted(grouped.items()):
        batch = []
        for current in sorted(data, key=lambda e: e["event_ms"]):
            if batch and current["event_ms"] - batch[-1]["event_ms"] > GAP_SECONDS * 1000:
                sessions.append(summarize(run, device, batch))
                batch = []
            batch.append(current)
        if batch:
            sessions.append(summarize(run, device, batch))
    return {"sessions": sessions, "anomaly_keys": sorted(anomalies)}


def summarize(run, device, data):
    start, end = data[0]["event_ms"], data[-1]["event_ms"]
    power = [e["power_w"] for e in data]
    return {"run_id": run, "device_id": device, "session_id": f"{run}|{device}|{start}|{end}",
            "start_ms": start, "end_ms": end, "duration_seconds": (end - start) // 1000,
            "event_count": len(data), "total_energy_wh": sum(power) * PERIOD_SECONDS / 3600,
            "avg_power_w": sum(power) / len(data), "min_power_w": min(power), "max_power_w": max(power)}


def check_summary(expected, actual):
    for field in ("run_id", "device_id", "session_id", "start_ms", "end_ms", "duration_seconds",
                  "event_count", "min_power_w", "max_power_w"):
        if actual.get(field) != expected[field]:
            raise AssertionError(f"{field}: {actual.get(field)!r} != {expected[field]!r}")
    for field in ("total_energy_wh", "avg_power_w"):
        if not math.isclose(actual[field], expected[field], rel_tol=1e-10, abs_tol=1e-9):
            raise AssertionError(f"{field}: {actual[field]} != {expected[field]}")
