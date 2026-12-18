"""Paired filter and parallel fan-out benchmarks for LR03 (real Cassandra)."""
from __future__ import annotations

import argparse
import random
import time
from datetime import datetime, time as utc_time, timedelta
from pathlib import Path

from benchmark_shmahailo import (
    BASE_KEYSPACE as KS, FIELDS, ROOT, atomic_csv, metrics, new_session,
    read_arguments, read_raw, expected_rows, window,
)
from solar_model import DAYS, DEVICE_COUNT, SEED, START_DAY, device_id, generate_day

HIGH = 600.0
CLEAR = 0.3
PROJECTION = "measured_at,power_kw,irradiance_w_m2,cloud_factor,weather_state"
OUT = ROOT / "results"
OBJECTS = ("irradiance", "cloud", "index")


def hour_expected(number, day, hour, kind):
    result = []
    for r in generate_day(number, day):
        if r.measured_at.hour != hour:
            continue
        if kind == "high_irradiance" and r.irradiance_w_m2 < HIGH:
            continue
        if kind == "clear_weather" and not r.cloud_factor < CLEAR:
            continue
        result.append((r.measured_at, r.power_kw, r.irradiance_w_m2,
                       r.cloud_factor, r.weather_state))
    return sorted(result, reverse=True)


def timed_select(session, query, args):
    t0 = time.perf_counter()
    rows = sorted(list(session.execute(query, args)), reverse=True)
    return rows, (time.perf_counter() - t0) * 1000


def create_object(session, obj):
    statements = [s.strip() for s in (ROOT / "optimization.cql").read_text().split(";") if s.strip()]
    if len(statements) != 3:
        raise RuntimeError("expected three DDL statements")
    start = time.perf_counter()
    session.execute(statements[OBJECTS.index(obj)], timeout=120)
    print(f"DDL ACCEPTED: {obj} | {(time.perf_counter()-start):.3f}s | "
          "Index/view build is asynchronous; wait and verify before reading.", flush=True)


def filter_experiment(session, iterations):
    base = f"SELECT {PROJECTION} FROM {KS}.telemetry_hourly WHERE device_id=? AND bucket_hour=?"
    high = f"SELECT {PROJECTION} FROM {KS}.mv_hourly_by_irradiance WHERE device_id=? AND bucket_hour=?"
    cloud = f"SELECT {PROJECTION} FROM {KS}.mv_hourly_by_cloud WHERE device_id=? AND bucket_hour=?"
    cases = {
        "high_irradiance": {
            "allow_filtering": (session.prepare(base + " AND irradiance_w_m2>=? ALLOW FILTERING"), HIGH),
            "materialized_view": (session.prepare(high + " AND irradiance_w_m2>=?"), HIGH),
        },
        "clear_weather": {
            "allow_filtering": (session.prepare(base + " AND cloud_factor<? ALLOW FILTERING"), CLEAR),
            "materialized_view": (session.prepare(cloud + " AND cloud_factor<?"), CLEAR),
            # weather_state = clear iff cloud_factor < 0.3 in the same source dataset.
            "secondary_index": (session.prepare(base + " AND weather_state=?"), "clear"),
        },
    }
    rng = random.Random(SEED + 401)
    trial_rows = []
    for kind, methods in cases.items():
        for i in range(-2, iterations):
            number = rng.randint(1, DEVICE_COUNT)
            day = START_DAY + timedelta(days=rng.randrange(DAYS))
            hour = rng.randint(10, 14) if kind == "high_irradiance" else rng.randrange(24)
            bucket = datetime.combine(day, utc_time(hour=hour))
            expected = hour_expected(number, day, hour, kind)
            order = list(methods)
            rng.shuffle(order)
            for method in order:
                query, filter_value = methods[method]
                values, latency = timed_select(session, query, (device_id(number), bucket, filter_value))
                if values != expected:
                    raise RuntimeError(f"{kind}/{method}/{number}/{bucket}: "
                                       f"returned {len(values)}, expected {len(expected)}. "
                                       "Check asynchronous MV/index build completion; do not report partial data.")
                if i >= 0:
                    trial_rows.append({"query": kind, "method": method, "iteration": i + 1,
                                       "device_id": device_id(number), "hour_utc": bucket.isoformat(),
                                       "rows": len(values), "latency_ms": round(latency, 6)})
        print(f"VERIFIED FILTER: {kind}, {iterations} iterations/method", flush=True)
    atomic_csv(OUT / "filter_trials.csv", trial_rows)
    summary = []
    for kind, methods in cases.items():
        ref = metrics([r["latency_ms"] for r in trial_rows
                       if r["query"] == kind and r["method"] == "allow_filtering"])
        for method in methods:
            rows = [r for r in trial_rows if r["query"] == kind and r["method"] == method]
            m = metrics([r["latency_ms"] for r in rows])
            row = {"query": kind, "method": method, "iterations": len(rows),
                   "mean_returned_rows": round(sum(r["rows"] for r in rows)/len(rows), 4),
                   **m, "speedup_p50": round(ref["p50_ms"] / m["p50_ms"], 4)}
            summary.append(row)
            print(f"{kind:16} {method:18} p50={m['p50_ms']:7.3f} "
                  f"p95={m['p95_ms']:7.3f} ms speedup={row['speedup_p50']:.3f}x", flush=True)
    atomic_csv(OUT / "filter_summary.csv", summary)


def read_parallel(session, prepared, identifier, start, end, concurrency):
    from cassandra.concurrent import execute_concurrent_with_args
    args = read_arguments("hourly", identifier, start, end)
    rows = []
    for success, result in execute_concurrent_with_args(session, prepared, args,
                                                        concurrency=concurrency,
                                                        raise_on_first_error=True):
        if not success:
            raise RuntimeError(str(result))
        rows.extend(result)  # materialize the complete result
    rows.sort(key=lambda r: r[0], reverse=True)
    return rows, len(args)


def fanout_experiment(session, iterations, concurrency):
    q = session.prepare(f"SELECT {','.join(FIELDS)} FROM {KS}.telemetry_hourly "
                        "WHERE device_id=? AND bucket_hour=? AND measured_at>=? AND measured_at<?")
    rng = random.Random(SEED + 402)
    trials = []
    for scenario in ("latest_100", "range_6h", "daily_aggregation"):
        for i in range(-2, iterations):
            number = rng.randint(1, DEVICE_COUNT)
            day = START_DAY + timedelta(days=rng.randrange(DAYS))
            identifier = device_id(number)
            start, end = window(day, scenario)
            expected = expected_rows(number, day, scenario)
            methods = ["sequential", "parallel"]
            rng.shuffle(methods)
            for method in methods:
                t0 = time.perf_counter()
                if method == "sequential":
                    rows, requests = read_raw(session, q, "hourly", identifier, start, end)
                else:
                    rows, requests = read_parallel(session, q, identifier, start, end, concurrency)
                if scenario == "latest_100":
                    rows = rows[:100]
                elapsed = (time.perf_counter() - t0) * 1000
                if rows != expected:
                    raise AssertionError(f"fanout mismatch: {scenario}/{method}/{identifier}/{day}")
                if i >= 0:
                    trials.append({"query": scenario, "method": method, "iteration": i+1,
                                   "device_id": identifier, "day": day.isoformat(),
                                   "requests": requests, "rows": len(rows),
                                   "latency_ms": round(elapsed, 6)})
        print(f"VERIFIED FANOUT: {scenario}", flush=True)
    atomic_csv(OUT / "fanout_trials.csv", trials)
    summary = []
    for scenario in ("latest_100", "range_6h", "daily_aggregation"):
        ref = metrics([r["latency_ms"] for r in trials
                       if r["query"] == scenario and r["method"] == "sequential"])
        for method in ("sequential", "parallel"):
            rows = [r for r in trials if r["query"] == scenario and r["method"] == method]
            m = metrics([r["latency_ms"] for r in rows])
            row = {"query": scenario, "method": method, "iterations": len(rows),
                   "requests": rows[0]["requests"], "returned_rows": rows[0]["rows"],
                   "concurrency_limit": 1 if method == "sequential" else concurrency,
                   **m, "speedup_p50": round(ref["p50_ms"]/m["p50_ms"], 4)}
            summary.append(row)
            print(f"{scenario:18} {method:10} p50={m['p50_ms']:.3f} "
                  f"p95={m['p95_ms']:.3f} ms speedup={row['speedup_p50']:.3f}x", flush=True)
    atomic_csv(OUT / "fanout_summary.csv", summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="cassandra1")
    parser.add_argument("--create", choices=OBJECTS)
    parser.add_argument("--stage", choices=("all", "filter", "fanout"), default="all")
    parser.add_argument("--iterations", type=int, default=50)
    parser.add_argument("--concurrency", type=int, default=8)
    args = parser.parse_args()
    if not 1 <= args.iterations <= 100 or not 1 <= args.concurrency <= 24:
        parser.error("iterations must be 1..100, concurrency 1..24")
    OUT.mkdir(exist_ok=True)
    cluster, session = new_session(args.host)
    try:
        if args.create:
            create_object(session, args.create)
        else:
            if args.stage in ("filter", "all"):
                filter_experiment(session, args.iterations)
            if args.stage in ("fanout", "all"):
                fanout_experiment(session, args.iterations, args.concurrency)
            print("SUCCESS: all sampled optimization results match deterministic source data.", flush=True)
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
