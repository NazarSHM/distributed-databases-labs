"""LR03 baseline: reproducible data loading, write and read measurements."""
from __future__ import annotations

import argparse
import csv
import json
import math
import random
import statistics
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, time as utc_midnight, timedelta
from pathlib import Path

from solar_model import (
    DAYS, DEVICE_COUNT, SAMPLES_PER_DAY, SAMPLES_PER_HOUR, SEED, START_DAY,
    aggregate_hour, device_id, generate_day, hour_batches, percentile,
)

ROOT = Path(__file__).resolve().parent
BASE_KEYSPACE = "solar_lr03_shmahailo"
RAW = ("simple", "hourly", "daily")
TABLES = {
    "simple": "telemetry_simple", "hourly": "telemetry_hourly",
    "daily": "telemetry_daily", "aggregate": "hourly_aggregates",
}
PAYLOAD = ("region", "power_kw", "irradiance_w_m2", "cloud_factor",
           "panel_tilt_deg", "efficiency_pct", "voltage_v", "current_a",
           "panel_temp_c", "weather_state")
FIELDS = ("measured_at",) + PAYLOAD
SCENARIOS = ("latest_hour", "latest_100", "range_6h", "daily_aggregation")


def metrics(latencies: list[float]) -> dict:
    return {"avg_ms": round(statistics.mean(latencies), 6),
            "p50_ms": round(percentile(latencies, 50), 6),
            "p95_ms": round(percentile(latencies, 95), 6),
            "p99_ms": round(percentile(latencies, 99), 6)}


def atomic_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        raise ValueError(f"no rows to write to {path}")
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(path)


def read_csv(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def config(args) -> dict:
    return {"devices": 2 if args.smoke else DEVICE_COUNT,
            "days": 1 if args.smoke else DAYS,
            "start_day": START_DAY.isoformat(), "step_minutes": 2,
            "seed": SEED, "keyspace": BASE_KEYSPACE + ("_smoke" if args.smoke else ""),
            "consistency": "LOCAL_QUORUM", "rf": {"datacenter1": 2, "datacenter2": 1}}


def new_session(host: str):
    # Import here so the model and pure benchmark functions can be tested without a driver.
    from cassandra import ConsistencyLevel
    from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
    from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
    from cassandra.query import tuple_factory
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="datacenter1")),
        consistency_level=ConsistencyLevel.LOCAL_QUORUM,
        request_timeout=90,
        row_factory=tuple_factory,
    )
    cluster = Cluster([host], port=9042,
                      execution_profiles={EXEC_PROFILE_DEFAULT: profile},
                      connect_timeout=15)
    return cluster, cluster.connect()


def create_schema(session, keyspace: str) -> None:
    # Keyspace name is one of two program constants, not arbitrary user input.
    sql = (ROOT / "schema.cql").read_text(encoding="utf-8").replace(BASE_KEYSPACE, keyspace)
    for statement in sql.split(";"):
        if statement.strip():
            session.execute(statement)
    replication = session.execute(
        "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name=%s",
        (keyspace,)
    ).one()[0]
    assert replication["class"].endswith("NetworkTopologyStrategy")
    if (str(replication.get("datacenter1")), str(replication.get("datacenter2"))) != ("2", "1"):
        raise RuntimeError(f"unexpected replication: {replication}")
    print(f"KEYSPACE: {keyspace} | RF 2+1 | LOCAL_QUORUM", flush=True)


def insert_columns(schema: str) -> tuple[str, ...]:
    if schema == "aggregate":
        return ("device_id", "bucket_date", "bucket_hour", "sample_count",
                "sum_power_kw", "avg_power_kw", "min_power_kw", "max_power_kw")
    extra = {"simple": (), "hourly": ("bucket_hour",), "daily": ("bucket_date",)}[schema]
    return ("device_id",) + extra + ("measured_at",) + PAYLOAD


def row_values(row, schema: str) -> tuple:
    if schema == "simple":
        prefix = (row.device_id, row.measured_at)
    elif schema == "hourly":
        prefix = (row.device_id, row.bucket_hour, row.measured_at)
    elif schema == "daily":
        prefix = (row.device_id, row.bucket_date, row.measured_at)
    else:
        raise ValueError(schema)
    return prefix + row.payload()


def data_batches(schema: str, cfg: dict):
    """Bounded generator. Each batch targets a single partition for every schema."""
    for number in range(1, cfg["devices"] + 1):
        for d in range(cfg["days"]):
            day = START_DAY + timedelta(days=d)
            rows = generate_day(number, day)
            if schema == "aggregate":
                # All 24 aggregate rows share (device_id, bucket_date).
                yield device_id(number), day.isoformat(), [
                    aggregate_hour(hour) for hour in hour_batches(rows)]
            else:
                for hour in hour_batches(rows):
                    yield device_id(number), hour[0].bucket_hour.isoformat(), [
                        row_values(row, schema) for row in hour]


def measure_batch(session, prepared, item):
    from cassandra import ConsistencyLevel
    from cassandra.query import BatchStatement, BatchType
    identifier, bucket, rows = item
    batch = BatchStatement(batch_type=BatchType.UNLOGGED,
                           consistency_level=ConsistencyLevel.LOCAL_QUORUM)
    for values in rows:
        batch.add(prepared, values)
    batch.is_idempotent = True  # deterministic upserts, not counters
    start = time.perf_counter()
    session.execute(batch)
    return {"device_id": identifier, "bucket": bucket, "rows": len(rows),
            "latency_ms": round((time.perf_counter() - start) * 1000, 6)}


def load_table(session, keyspace: str, schema: str, cfg: dict,
               output: Path, concurrency: int, allow_upsert: bool) -> dict:
    table = TABLES[schema]
    full = f"{keyspace}.{table}"
    nonempty = session.execute(f"SELECT device_id FROM {full} LIMIT 1").one() is not None
    if nonempty and not allow_upsert:
        raise RuntimeError(
            f"{table} has rows but no completed checkpoint. No data deleted. "
            "If resuming an interrupted load use --allow-upsert; "
            "timings will be labelled upsert, not fresh insert.")
    cols = insert_columns(schema)
    prep = session.prepare(f"INSERT INTO {full} ({','.join(cols)}) VALUES "
                           f"({','.join('?' for _ in cols)})")
    expected = cfg["devices"] * cfg["days"] * (24 if schema == "aggregate" else SAMPLES_PER_DAY)
    print(f"LOAD {table}: {expected:,} rows | concurrency={concurrency} | "
          f"{'upsert' if nonempty else 'fresh'}", flush=True)
    records, count = [], 0
    progress_interval = max(100, expected // 10)
    threshold = progress_interval
    start = time.perf_counter()
    # Limit outstanding batch payloads to at most 2 * concurrency.
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        pending = set()
        def collect(done):
            nonlocal count, threshold
            for future in done:
                result = future.result()
                records.append(result)
                count += result["rows"]
            if count >= threshold or count == expected:
                elapsed = time.perf_counter() - start
                print(f"  {table}: {count:,}/{expected:,} | "
                      f"{count/elapsed:,.0f} rows/s | {elapsed:.1f} s", flush=True)
                while threshold <= count:
                    threshold += progress_interval

        for item in data_batches(schema, cfg):
            pending.add(executor.submit(measure_batch, session, prep, item))
            if len(pending) >= 2 * concurrency:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                collect(done)
        while pending:
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            collect(done)
    elapsed = time.perf_counter() - start
    if count != expected:
        raise AssertionError(f"{table}: acknowledged {count}, expected {expected}")
    atomic_csv(output / f"write_batches_{schema}.csv", records)
    result = {"schema": schema, "table": table, "mode": "upsert" if nonempty else "fresh",
              "expected_rows": expected, "acknowledged_rows": count,
              "batches": len(records), "max_batch_rows": max(x["rows"] for x in records),
              "concurrency": concurrency, "elapsed_s": round(elapsed, 6),
              "rows_per_s": round(count / elapsed, 3),
              "consistency": "LOCAL_QUORUM", **metrics([r["latency_ms"] for r in records])}
    print(f"COMPLETE {table}: {count:,} rows | {result['rows_per_s']:,.1f} rows/s | "
          f"batch P95 {result['p95_ms']:.3f} ms", flush=True)
    return result


def load_all(session, cfg, output: Path, concurrency: int, allow_upsert: bool):
    summary_file = output / "write_summary.csv"
    completed = {row["schema"]: row for row in read_csv(summary_file)}
    for schema in (*RAW, "aggregate"):
        expected = cfg["devices"] * cfg["days"] * (24 if schema == "aggregate" else SAMPLES_PER_DAY)
        if schema in completed:
            if int(completed[schema]["acknowledged_rows"]) != expected:
                raise RuntimeError(f"checkpoint count mismatch for {schema}")
            print(f"SKIP {TABLES[schema]}: completed checkpoint", flush=True)
            continue
        completed[schema] = load_table(session, cfg["keyspace"], schema, cfg,
                                       output, concurrency, allow_upsert)
        atomic_csv(summary_file, [completed[x] for x in (*RAW, "aggregate") if x in completed])
    print("ALL FOUR TABLE LOADS COMPLETED", flush=True)


def window(day, scenario: str):
    end = datetime.combine(day + timedelta(days=1), utc_midnight.min)
    hours = {"latest_hour": 1, "latest_100": 4, "range_6h": 6, "daily_aggregation": 24}
    return end - timedelta(hours=hours[scenario]), end


def read_arguments(schema: str, identifier: str, start: datetime, end: datetime) -> list[tuple]:
    if not start < end:
        raise ValueError("invalid range")
    if schema == "simple":
        return [(identifier, start, end)]
    if schema == "daily":
        if start.date() != (end - timedelta(microseconds=1)).date():
            raise ValueError("daily range must be within one bucket")
        return [(identifier, start.date(), start, end)]
    if schema == "hourly":
        result = []
        hour = start.replace(minute=0, second=0, microsecond=0)
        while hour < end:
            next_hour = hour + timedelta(hours=1)
            result.append((identifier, hour, max(start, hour), min(end, next_hour)))
            hour = next_hour
        return result
    raise ValueError(schema)


def read_raw(session, prepared, schema, identifier, start, end):
    params = read_arguments(schema, identifier, start, end)
    rows = []
    # Deliberately sequential fan-out for baseline; optimized fan-out is a later experiment.
    for values in params:
        rows.extend(session.execute(prepared, values))
    rows.sort(key=lambda r: r[0], reverse=True)
    return rows, len(params)


def power_summary(rows: list[tuple]) -> tuple:
    powers = [row[2] for row in rows]  # measured_at, region, power_kw, ...
    return (len(powers), math.fsum(powers) / len(powers), min(powers), max(powers))


def aggregate_summary(rows: list[tuple]) -> tuple:
    # bucket_hour, sample_count, sum_power_kw, avg_power_kw, min, max
    count = sum(r[1] for r in rows)
    return (count, math.fsum(r[2] for r in rows) / count,
            min(r[4] for r in rows), max(r[5] for r in rows))


def equal_summary(a, b) -> bool:
    return a[0] == b[0] and all(math.isclose(x, y, rel_tol=1e-10, abs_tol=1e-10)
                                for x, y in zip(a[1:], b[1:]))


def expected_rows(number: int, day, scenario: str):
    start, end = window(day, scenario)
    rows = [(r.measured_at,) + r.payload() for r in generate_day(number, day)
            if start <= r.measured_at < end]
    rows.reverse()
    if scenario == "latest_100":
        rows = rows[:100]
    return rows


def benchmark(session, cfg, output: Path, iterations: int):
    keyspace = cfg["keyspace"]
    queries = {}
    for schema in RAW:
        restriction = {"simple": "", "hourly": " AND bucket_hour=?",
                       "daily": " AND bucket_date=?"}[schema]
        queries[schema] = session.prepare(
            f"SELECT {','.join(FIELDS)} FROM {keyspace}.{TABLES[schema]} "
            f"WHERE device_id=?{restriction} AND measured_at>=? AND measured_at<?")
    agg_query = session.prepare(
        f"SELECT bucket_hour,sample_count,sum_power_kw,avg_power_kw,min_power_kw,max_power_kw "
        f"FROM {keyspace}.hourly_aggregates WHERE device_id=? AND bucket_date=?")
    rng = random.Random(SEED + 99)
    trials = []
    # Include two warm-up trials per scenario, excluded from statistics.
    for scen in SCENARIOS:
        for i in range(-2, iterations):
            number = rng.randint(1, cfg["devices"])
            day = START_DAY + timedelta(days=rng.randrange(cfg["days"]))
            identifier = device_id(number)
            start, end = window(day, scen)
            expected = expected_rows(number, day, scen)
            schemas = list(RAW)
            rng.shuffle(schemas)
            for schema in schemas:
                t0 = time.perf_counter()
                rows, requests = read_raw(session, queries[schema], schema, identifier, start, end)
                physical_rows = len(rows)
                if scen == "latest_100":
                    rows = rows[:100]
                aggregation = power_summary(rows) if scen == "daily_aggregation" else None
                duration = (time.perf_counter() - t0) * 1000
                # Check all returned timestamps and values, not just row counts.
                if rows != expected:
                    raise AssertionError(f"{schema}/{scen}/{identifier}/{day}: mismatch "
                                         f"({len(rows)} vs {len(expected)} rows)")
                if aggregation is not None and not equal_summary(aggregation, power_summary(expected)):
                    raise AssertionError("raw aggregation mismatch")
                if i >= 0:
                    trials.append({"schema": schema, "query": scen, "iteration": i + 1,
                                   "device_id": identifier, "day": day.isoformat(),
                                   "requests": requests, "rows_read": physical_rows,
                                   "source_samples": len(rows),
                                   "latency_ms": round(duration, 6)})
            if scen == "daily_aggregation":
                t0 = time.perf_counter()
                aggregates = list(session.execute(agg_query, (identifier, day)))
                a = aggregate_summary(aggregates)
                duration = (time.perf_counter() - t0) * 1000
                if len(aggregates) != 24 or not equal_summary(a, power_summary(expected)):
                    raise AssertionError(f"aggregate mismatch: {identifier}/{day}")
                if i >= 0:
                    trials.append({"schema": "aggregate", "query": scen, "iteration": i + 1,
                                   "device_id": identifier, "day": day.isoformat(),
                                   "requests": 1, "rows_read": len(aggregates),
                                   "source_samples": a[0], "latency_ms": round(duration, 6)})
        print(f"VERIFIED {scen}: {iterations} trials per applicable schema", flush=True)
    atomic_csv(output / "read_trials.csv", trials)
    summary = []
    for schema in (*RAW, "aggregate"):
        for scen in SCENARIOS:
            rows = [r for r in trials if r["schema"] == schema and r["query"] == scen]
            if not rows:
                continue
            result = {"schema": schema, "query": scen, "iterations": len(rows),
                      "requests": rows[0]["requests"], "rows_read": rows[0]["rows_read"],
                      "source_samples": rows[0]["source_samples"],
                      **metrics([r["latency_ms"] for r in rows])}
            summary.append(result)
            print(f"{schema:9} {scen:18} requests={result['requests']:2} "
                  f"rows={result['rows_read']:3} avg={result['avg_ms']:7.3f} ms "
                  f"p95={result['p95_ms']:7.3f} ms p99={result['p99_ms']:7.3f} ms",
                  flush=True)
    atomic_csv(output / "read_summary.csv", summary)
    print("SUCCESS: sampled read results match deterministic source data in all schemas; "
          "daily aggregates verified.", flush=True)


def planned_partitions(cfg: dict) -> list[dict]:
    n, d = cfg["devices"], cfg["days"]
    rows = [
        ("simple", n, d * SAMPLES_PER_DAY),
        ("hourly", n * d * 24, SAMPLES_PER_HOUR),
        ("daily", n * d, SAMPLES_PER_DAY),
        ("aggregate", n * d, 24),
    ]
    return [{"schema": schema, "logical_partitions": partitions,
             "rows_per_partition": count, "total_rows": partitions * count,
             "basis": "theoretical from deterministic dataset; not SSTable bytes"}
            for schema, partitions, count in rows]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="cassandra1")
    parser.add_argument("--smoke", action="store_true", help="separate two-device, one-day keyspace")
    parser.add_argument("--stage", choices=("load", "benchmark", "all"), default="all")
    parser.add_argument("--concurrency", type=int, default=12)
    parser.add_argument("--iterations", type=int, default=None)
    parser.add_argument("--allow-upsert", action="store_true", help="resume partial load; mark timing as upsert")
    args = parser.parse_args()
    if not 1 <= args.concurrency <= 48:
        parser.error("concurrency must be 1..48")
    iterations = args.iterations if args.iterations is not None else (3 if args.smoke else 50)
    if not 1 <= iterations <= 100:
        parser.error("iterations must be 1..100")
    cfg = config(args)
    out = ROOT / ("results_smoke" if args.smoke else "results")
    out.mkdir(exist_ok=True)
    config_path = out / "run_config.json"
    if config_path.exists() and json.loads(config_path.read_text()) != cfg:
        raise RuntimeError("run configuration differs from previous checkpoint")
    config_path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    atomic_csv(out / "planned_partitions.csv", planned_partitions(cfg))
    print(f"DATA: {cfg['devices']} devices x {cfg['days']} days x {SAMPLES_PER_DAY} readings/day "
          f"= {cfg['devices'] * cfg['days'] * SAMPLES_PER_DAY:,} unique readings; "
          "same data in three raw tables", flush=True)
    cluster, session = new_session(args.host)
    try:
        create_schema(session, cfg["keyspace"])
        if args.stage in ("load", "all"):
            load_all(session, cfg, out, args.concurrency, args.allow_upsert)
        if args.stage in ("benchmark", "all"):
            loaded = {r["schema"] for r in read_csv(out / "write_summary.csv")}
            if loaded != set(TABLES):
                raise RuntimeError("complete all four table loads before benchmarking")
            benchmark(session, cfg, out, iterations)
        print(f"Results: {out}", flush=True)
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
