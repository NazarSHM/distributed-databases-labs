"""Generate reproducible synthetic records for variant 1C."""

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean

DEVICE_COUNT = 50
RECORD_SIZE = 256
START = datetime(2026, 12, 18, 12, tzinfo=timezone.utc)
ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"

# Aliases for the compact wire format; variant-specific fields retain their names.
ALIASES = {
    "timestamp": "ts",
    "efficiency": "eff",
    "temperature": "temp",
    "voltage": "volt",
    "current": "amp",
    "status": "st",
    "location": "loc",
    "maintenance_hours": "mh",
}


def generate_records(count=1000, seed=21):
    if count < 1:
        raise ValueError("count must be positive")

    rng = random.Random(seed)
    devices = [
        {
            "device_id": f"SOLAR_KV_{i:03d}",
            "location": {
                "lat": round(rng.uniform(50, 51), 4),
                "lon": round(rng.uniform(30, 31), 4),
            },
            "maintenance_hours": rng.randint(100, 3000),
            "panel_tilt": rng.choice(("optimal", "suboptimal", "fixed")),
        }
        for i in range(1, DEVICE_COUNT + 1)
    ]

    for i in range(count):
        device = devices[i % DEVICE_COUNT]
        timestamp = START + timedelta(seconds=10 * (i // DEVICE_COUNT))
        cloud = round(rng.uniform(0, 1), 2)
        irradiance = round(100 + (1 - cloud) * rng.uniform(850, 1100), 1)
        voltage = round(rng.uniform(350, 450), 1)
        current = round(min(25000 / voltage, 10 + 50 * (irradiance - 100) / 1100), 1)
        power = round(min(25.0, voltage * current / 1000), 2)
        status = "maintenance" if rng.random() < 0.02 else (
            "standby" if irradiance < 200 else "generating"
        )

        yield {
            "device_id": device["device_id"],
            "timestamp": timestamp.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "power_output": power,
            "efficiency": round(rng.uniform(15, 22), 1),
            "temperature": round(25 + 40 * (irradiance - 100) / 1100, 1),
            "voltage": voltage,
            "current": current,
            "status": status,
            "location": device["location"].copy(),
            "maintenance_hours": device["maintenance_hours"],
            "irradiance": irradiance,
            "cloud_factor": cloud,
            "panel_tilt": device["panel_tilt"],
        }


def encode_full(record):
    return json.dumps(record, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def encode_256(record):
    compact = {ALIASES.get(key, key): value for key, value in record.items()}
    location = compact["loc"]
    compact["loc"] = [location["lat"], location["lon"]]
    payload = encode_full(compact)
    if len(payload) > RECORD_SIZE:
        raise ValueError(f"Compact record is too large: {len(payload)} bytes")
    # JSON permits trailing whitespace; the Kafka value is exactly 256 bytes.
    return payload.ljust(RECORD_SIZE, b" ")


def decode_256(payload):
    aliases = {value: key for key, value in ALIASES.items()}
    compact = json.loads(payload)
    record = {aliases.get(key, key): value for key, value in compact.items()}
    lat, lon = record["location"]
    record["location"] = {"lat": lat, "lon": lon}
    return record


def write_dataset(count, seed, directory=DATA):
    directory.mkdir(parents=True, exist_ok=True)
    full_path = directory / "solar_full.jsonl"
    wire_path = directory / "solar_256.jsonl"
    sizes, padding = [], []

    with full_path.open("wb") as full_file, wire_path.open("wb") as wire_file:
        for record in generate_records(count, seed):
            full = encode_full(record)
            wire = encode_256(record)
            sizes.append(len(full))
            padding.append(len(wire) - len(wire.rstrip(b" ")))
            full_file.write(full + b"\n")
            wire_file.write(wire + b"\n")

    print(f"Generated records: {count}")
    print(f"Devices: {min(count, DEVICE_COUNT)}")
    print(f"Full JSON: {mean(sizes):.2f} bytes/record on average")
    print(f"Compact JSON: {RECORD_SIZE} bytes/record (excluding newline)")
    print(f"Mean trailing padding: {mean(padding):.2f} bytes/record")
    print(f"Full dataset: {full_path}")
    print(f"Wire dataset: {wire_path}")
    print("Sample:")
    with full_path.open("r", encoding="ascii") as file:
        print(file.readline().strip())

    return full_path, wire_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=21)
    args = parser.parse_args()
    write_dataset(args.count, args.seed)
