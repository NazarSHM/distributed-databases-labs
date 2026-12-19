"""Pure simulation for LR05: 50 stations, 1–25 MW, deterministic forced incident."""
from __future__ import annotations

import math
import random
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Iterable

OFFLINE, ONLINE, MAINTENANCE = 0, 1, 2
STATIONS = tuple(f"SOLAR_KV_{i:03d}" for i in range(1, 51))
SCENARIOS = {"normal", "baseline", "fault", "recovery"}
FORCED_OFFLINE = frozenset(STATIONS[:7])
ZERO = STATIONS[7]
DROP = STATIONS[8]
HOT = STATIONS[9]
REPAIR = STATIONS[10]
VOLTAGE = STATIONS[11]


@dataclass(frozen=True)
class Site:
    station: str
    capacity_mw: float
    panel_efficiency: float


def make_sites(seed: int = 2026) -> tuple[Site, ...]:
    rng = random.Random(seed)
    return tuple(Site(s, round(rng.uniform(1, 25), 2), round(rng.uniform(17, 22), 2))
                 for s in STATIONS)


def sunlight(hour: float) -> float:
    return math.sin(math.pi * (hour - 6) / 14) if 6 < hour < 20 else 0.0


def kyiv_hour(timestamp: float) -> float:
    t = datetime.fromtimestamp(timestamp, ZoneInfo("Europe/Kyiv"))
    return t.hour + t.minute / 60 + t.second / 3600


def frame(sites: Iterable[Site], rng: random.Random, hour: float,
          scenario: str, sample_ms: int) -> list[dict]:
    if scenario not in SCENARIOS:
        raise ValueError(f"Unknown scenario: {scenario}")
    sun = sunlight(hour)
    result = []
    for site in sites:
        # In normal stochastic mode, each station/tick is an independent 5% trial.
        status = OFFLINE if scenario == "normal" and rng.random() < 0.05 else ONLINE
        cloud = rng.uniform(0.0, 0.20)
        irradiance = round(1000 * sun * (1 - cloud), 2)
        temperature = round(20 + 30 * irradiance / 1000 + rng.uniform(-2, 2), 2)
        efficiency = round(site.panel_efficiency * (1 - 0.003 * max(0, temperature - 25)), 2)
        expected = round(site.capacity_mw * irradiance / 1000, 5)
        power = round(min(site.capacity_mw, expected * rng.uniform(0.95, 1.02)), 5)
        voltage, frequency = rng.uniform(218, 222), rng.uniform(49.9, 50.1)
        if scenario == "fault":
            if site.station in FORCED_OFFLINE:
                status = OFFLINE
            elif site.station == ZERO:
                power = 0.0
            elif site.station == DROP:
                power = round(expected * 0.2, 5)
            elif site.station == HOT:
                temperature, efficiency = 76.0, 11.0
                power = round(expected * 0.5, 5)
            elif site.station == REPAIR:
                status = MAINTENANCE
            elif site.station == VOLTAGE:
                voltage = 237.0
        if status != ONLINE:
            power = 0.0
        result.append(dict(kind="telemetry", station=site.station, sample_ms=sample_ms,
                           status=status, capacity_mw=site.capacity_mw, power_mw=power,
                           expected_mw=expected, temperature_c=temperature,
                           irradiance_w_m2=irradiance, efficiency_pct=efficiency,
                           voltage_kv=round(voltage, 2), frequency_hz=round(frequency, 3),
                           cloud_fraction=round(cloud, 4), simulation_hour=round(hour, 5),
                           scenario=scenario))
    return result


def event_types(previous: dict | None, current: dict) -> list[str]:
    old_status = previous["status"] if previous else ONLINE
    new_status = current["status"]
    types = []
    if old_status != new_status:
        types.append({OFFLINE: "disconnect", ONLINE: "recovery", MAINTENANCE: "maintenance"}[new_status])
    if new_status == ONLINE and current["temperature_c"] > 60 and (
        previous is None or previous["temperature_c"] <= 60 or old_status != ONLINE
    ):
        types.append("overheating")
    if new_status == ONLINE and current["irradiance_w_m2"] > 500 and current["power_mw"] == 0 and (
        previous is None or previous["power_mw"] > 0 or old_status != ONLINE
    ):
        types.append("zero_production")
    return types
