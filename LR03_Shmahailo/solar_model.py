"""Deterministic, synthetic solar telemetry; all times are naive UTC for CQL."""
from __future__ import annotations

import math
import random
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from statistics import mean

DEVICE_COUNT = 50
DAYS = 30
STEP_MINUTES = 2
SAMPLES_PER_HOUR = 60 // STEP_MINUTES
SAMPLES_PER_DAY = 24 * SAMPLES_PER_HOUR
LAST_DAY = date(2026, 12, 18)
START_DAY = LAST_DAY - timedelta(days=DAYS - 1)
SEED = 2103
REGIONS = ("Boryspil", "Brovary", "Bucha", "Fastiv", "Obukhiv")
# Educational solar profile, not a reconstruction of actual Kyiv weather.
PROFILE = ((0, 0), (5, 0), (6, .18), (9, .56), (12, .94),
           (13, 1), (14, .94), (17, .45), (19, .12), (21, 0), (24, 0))


@dataclass(frozen=True)
class Sample:
    device_id: str
    measured_at: datetime
    region: str
    power_kw: float
    irradiance_w_m2: float
    cloud_factor: float
    panel_tilt_deg: int
    efficiency_pct: float
    voltage_v: float
    current_a: float
    panel_temp_c: float
    weather_state: str

    @property
    def bucket_hour(self) -> datetime:
        return self.measured_at.replace(minute=0, second=0, microsecond=0)

    @property
    def bucket_date(self) -> date:
        return self.measured_at.date()

    def payload(self) -> tuple:
        return (self.region, self.power_kw, self.irradiance_w_m2,
                self.cloud_factor, self.panel_tilt_deg, self.efficiency_pct,
                self.voltage_v, self.current_a, self.panel_temp_c,
                self.weather_state)


def daylight(hour: float) -> float:
    if not 0 <= hour <= 24:
        raise ValueError("hour outside 0..24")
    for (a, x), (b, y) in zip(PROFILE, PROFILE[1:]):
        if a <= hour <= b:
            return x + (y - x) * (hour - a) / (b - a)
    raise AssertionError("invalid profile")


def device_id(number: int) -> str:
    if not 1 <= number <= DEVICE_COUNT:
        raise ValueError("device number outside 1..50")
    return f"SOLAR_KV_{number:03d}"


def generate_day(number: int, day: date) -> list[Sample]:
    identifier = device_id(number)
    region = REGIONS[(number - 1) // 10]
    fixed = random.Random(SEED + number)
    capacity = fixed.uniform(4.0, 5.2)
    tilt = fixed.randint(25, 40)
    rng = random.Random(SEED + number * 100_000 + day.toordinal())
    cloud_base = rng.uniform(.03, .85)
    hourly_cloud = []
    cloud = cloud_base
    for _ in range(24):
        cloud = min(.98, max(0., .7 * cloud + .3 * cloud_base + rng.uniform(-.22, .22)))
        hourly_cloud.append(cloud)
    start = datetime.combine(day, time.min)
    rows = []
    for k in range(SAMPLES_PER_DAY):
        t = start + timedelta(minutes=k * STEP_MINUTES)
        light = daylight(k * STEP_MINUTES / 60)
        cloud = round(min(.99, max(0., hourly_cloud[t.hour] + rng.uniform(-.06, .06))), 3)
        # Irradiance and output share the same cloud attenuation model.
        irradiance = round(1000 * light * (1 - .70 * cloud), 2)
        ambient = 8 + 9 * light + rng.uniform(-1.5, 1.5)
        temp = round(ambient + .028 * irradiance, 2)
        efficiency = round(max(13., min(22., 20.2 - .09 * (temp - 25)
                                          - .8 * cloud + rng.uniform(-.25, .25))), 2)
        power = round(max(0., capacity * irradiance / 1000
                          * efficiency / 20.2 * (1 - abs(tilt - 32) / 200)), 4)
        voltage = round(370 + .025 * irradiance + rng.uniform(-3, 3), 2)
        current = round(power * 1000 / voltage, 3)
        rows.append(Sample(identifier, t, region, power, irradiance, cloud, tilt,
                           efficiency, voltage, current, temp,
                           "clear" if cloud < .3 else "cloudy"))
    return rows


def hour_batches(rows: list[Sample]):
    """Every yielded list is wholly within one device-hour."""
    for start in range(0, len(rows), SAMPLES_PER_HOUR):
        hour = rows[start:start + SAMPLES_PER_HOUR]
        assert all(r.device_id == hour[0].device_id and
                   r.bucket_hour == hour[0].bucket_hour for r in hour)
        yield hour


def aggregate_hour(rows: list[Sample]) -> tuple:
    if not rows:
        raise ValueError("empty hour")
    p = [r.power_kw for r in rows]
    return (rows[0].device_id, rows[0].bucket_date, rows[0].bucket_hour,
            len(p), math.fsum(p), mean(p), min(p), max(p))


def percentile(values: list[float], percent: float) -> float:
    if not values or not 0 <= percent <= 100:
        raise ValueError("invalid percentile")
    ordered = sorted(values)
    i = (len(ordered) - 1) * percent / 100
    low, high = math.floor(i), math.ceil(i)
    return ordered[low] + (ordered[high] - ordered[low]) * (i - low)
