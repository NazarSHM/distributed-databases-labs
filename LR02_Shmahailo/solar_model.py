"""Reproducible, synthetic solar monitoring data for Cassandra lab 2 (1C)."""
from __future__ import annotations

import math
import random
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from statistics import mean
from typing import Iterable, Protocol

DAY = date(2026, 12, 18)
REGIONS = ("Boryspil", "Brovary", "Bucha", "Fastiv", "Obukhiv")
STATION_COUNT = 50
STEP_MINUTES = 10
SAMPLES_PER_STATION = 24 * 60 // STEP_MINUTES
SEED = 21


@dataclass(frozen=True)
class Sample:
    station_id: str
    region: str
    reading_day: date
    measured_at: datetime
    power_kw: float
    voltage_v: float
    current_a: float
    panel_temp_c: float
    irradiance_w_m2: float
    ambient_temp_c: float
    cloud_factor: float


class PowerRecord(Protocol):
    station_id: str
    region: str
    measured_at: datetime
    power_kw: float


def station_region(station_number: int) -> str:
    if not 1 <= station_number <= STATION_COUNT:
        raise ValueError("station number must be in 1..50")
    return REGIONS[(station_number - 1) // 10]


def generate_samples(day: date = DAY, seed: int = SEED) -> list[Sample]:
    rng = random.Random(seed)
    start = datetime.combine(day, time.min)  # UTC, as used by the driver.
    samples: list[Sample] = []
    for i in range(1, STATION_COUNT + 1):
        station = f"SOLAR_KV_{i:03d}"
        region = station_region(i)
        capacity = rng.uniform(16.0, 25.0)
        cloud_base = rng.uniform(0.10, 0.60)
        for k in range(SAMPLES_PER_STATION):
            stamp = start + timedelta(minutes=k * STEP_MINUTES)
            hour = k * STEP_MINUTES / 60
            # Simplified daylight profile; the data are not measured weather.
            daylight = (math.sin(math.pi * (hour - 6) / 10)
                        if 6 < hour < 16 else 0.0)
            cloud = min(0.95, max(0.0, cloud_base + rng.uniform(-0.2, 0.2)))
            irradiance = round(1000 * daylight * (1 - 0.65 * cloud), 2)
            ambient = round(2.0 + 8.0 * daylight + rng.uniform(-1.5, 1.5), 2)
            temp = round(ambient + 0.035 * irradiance, 2)
            power = round(capacity * irradiance / 1000, 3)
            voltage = round(370 + 0.035 * irradiance + rng.uniform(-4, 4), 2)
            current = round(power * 1000 / voltage, 3)
            samples.append(Sample(station, region, day, stamp, power, voltage,
                                  current, temp, irradiance, ambient, round(cloud, 3)))
    return samples


def summarize_power(records: Iterable[PowerRecord]) -> dict[str, float | int]:
    powers = [r.power_kw for r in records]
    if not powers:
        raise ValueError("no samples")
    return {
        "samples": len(powers),
        "energy_kwh": round(sum(powers) * STEP_MINUTES / 60, 6),
        "mean_power_kw": round(mean(powers), 6),
        "peak_power_kw": round(max(powers), 6),
    }


def group_by_station(records: Iterable[PowerRecord]) -> dict[str, list[PowerRecord]]:
    result: dict[str, list[PowerRecord]] = defaultdict(list)
    for record in records:
        result[record.station_id].append(record)
    return dict(result)


def group_by_region(records: Iterable[PowerRecord]) -> dict[str, list[PowerRecord]]:
    result: dict[str, list[PowerRecord]] = defaultdict(list)
    for record in records:
        result[record.region].append(record)
    return dict(result)


def hourly_profile(records: Iterable[PowerRecord]) -> list[dict[str, int | float]]:
    hours: dict[int, list[float]] = defaultdict(list)
    for record in records:
        hours[record.measured_at.hour].append(record.power_kw)
    if set(hours) != set(range(24)):
        raise ValueError("expected all 24 UTC hours")
    return [{"hour_utc": h, "samples": len(hours[h]),
             "mean_power_kw": round(mean(hours[h]), 6),
             "max_power_kw": round(max(hours[h]), 6)}
            for h in range(24)]


def percentile(values: list[float], percent: float) -> float:
    if not values or not 0 <= percent <= 100:
        raise ValueError("invalid percentile request")
    data = sorted(values)
    position = (len(data) - 1) * percent / 100
    lower = math.floor(position)
    upper = math.ceil(position)
    return data[lower] + (data[upper] - data[lower]) * (position - lower)
