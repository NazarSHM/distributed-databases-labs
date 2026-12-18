"""Write, validate and benchmark lab 2 solar telemetry on Apache Cassandra."""
from __future__ import annotations

import argparse
import csv
import json
import time
from datetime import datetime, time as datetime_time, timedelta, timezone
from pathlib import Path
from statistics import median

from solar_model import (
    DAY, REGIONS, SAMPLES_PER_STATION, SEED, STATION_COUNT, STEP_MINUTES,
    generate_samples, group_by_region, group_by_station, hourly_profile,
    percentile, summarize_power,
)

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
KEYSPACE = "solar_shmahailo"
READING_FIELDS = (
    "station_id, measured_at, region, power_kw, voltage_v, current_a, panel_temp_c"
)
START = datetime.combine(DAY, datetime_time.min)
END = START + timedelta(days=1)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def write_csv(name, rows):
    require(bool(rows), f"No data for {name}")
    with (RESULTS / name).open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def create_schema(session):
    for query in (ROOT / "schema.cql").read_text(encoding="utf-8").split(";"):
        if query.strip():
            session.execute(query.strip())
    session.set_keyspace(KEYSPACE)


def write_rows(session, table, columns, rows, concurrency):
    from cassandra.concurrent import execute_concurrent_with_args

    values = list(rows)
    markers = ", ".join(["?"] * len(columns))
    query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({markers})"
    statement = session.prepare(query)
    started = time.perf_counter()
    outcomes = execute_concurrent_with_args(
        session, statement, values, concurrency=concurrency, raise_on_first_error=True,
    )
    elapsed = time.perf_counter() - started
    require(len(outcomes) == len(values), f"{table}: incomplete acknowledgments")
    for success, result in outcomes:
        if not success:
            raise RuntimeError(f"{table}: insert failed") from result
    rate = len(values) / elapsed
    print(f"INSERT {table:27s} {len(values):5d}/{len(values):5d} rows | "
          f"{elapsed:8.3f} s | {rate:9.2f} rows/s")
    return {"table": table, "rows": len(values), "seconds": elapsed,
            "rows_per_sec": rate, "concurrency": concurrency}


def power_fields(r):
    return r.power_kw, r.voltage_v, r.current_a, r.panel_temp_c


def reading_signature(r):
    return (r.station_id, r.measured_at, r.region, *power_fields(r))


def weather_signature(r):
    return (r.station_id, r.measured_at, r.region,
            r.irradiance_w_m2, r.ambient_temp_c, r.cloud_factor)


def assert_equivalent(actual, expected, signature, label):
    """Compare unordered records including fields and duplicate multiplicity."""
    require(len(actual) == len(expected), f"{label}: different row count")
    require(sorted(map(signature, actual)) == sorted(map(signature, expected)),
            f"{label}: different records")


def power_summary_tuple(summary):
    return (summary["samples"], summary["energy_kwh"],
            summary["mean_power_kw"], summary["peak_power_kw"])


def verify_aggregate(row, summary, label):
    require(row.samples == summary["samples"], f"{label}: invalid sample count")
    for name in ("energy_kwh", "mean_power_kw", "peak_power_kw"):
        require(abs(getattr(row, name) - summary[name]) < 0.00001,
                f"{label}: invalid {name}")


def timed_query(query):
    start = time.perf_counter_ns()
    rows = query()
    return rows, (time.perf_counter_ns() - start) / 1_000_000


def run_paired_benchmark(workload, alternatives, expected, repeats):
    """Repeated, interleaved full materialization of logically identical results."""
    # Warm both paths and verify each returns the same expected records.
    for _ in range(3):
        for _, _, query in alternatives:
            assert_equivalent(query(), expected, reading_signature, workload)
    trials = []
    for i in range(repeats):
        order = alternatives if i % 2 == 0 else list(reversed(alternatives))
        for schema, query_count, query in order:
            rows, latency = timed_query(query)
            assert_equivalent(rows, expected, reading_signature, workload)
            trials.append({"workload": workload, "schema": schema, "trial": i + 1,
                           "queries_per_trial": query_count, "returned_rows": len(rows),
                           "latency_ms": latency})
    summaries = []
    for schema, _, _ in alternatives:
        matching = [r for r in trials if r["schema"] == schema]
        times = [r["latency_ms"] for r in matching]
        summaries.append({
            "workload": workload, "schema": schema, "trials": len(times),
            "queries_per_trial": matching[0]["queries_per_trial"],
            "returned_rows": matching[0]["returned_rows"],
            "median_ms": median(times), "p95_ms": percentile(times, 95),
            "min_ms": min(times), "max_ms": max(times),
        })
    return trials, summaries


def run(session, concurrency, repeats):
    create_schema(session)
    print(f"KEYSPACE: {KEYSPACE} | rf=1 | datacenter1")
    source = generate_samples()
    stations = group_by_station(source)
    regions = group_by_region(source)
    print(f"DATA: {len(stations)} stations, {len(regions)} regions, "
          f"{len(source)} samples, {DAY.isoformat()} UTC, {STEP_MINUTES}-minute interval")
    inserts = [
        write_rows(session, "readings_by_station",
                   ("station_id", "measured_at", "region", "reading_day",
                    "power_kw", "voltage_v", "current_a", "panel_temp_c"),
                   ((r.station_id, r.measured_at, r.region, r.reading_day, *power_fields(r))
                    for r in source), concurrency),
        write_rows(session, "weather_by_station",
                   ("station_id", "reading_day", "measured_at", "region",
                    "irradiance_w_m2", "ambient_temp_c", "cloud_factor"),
                   ((r.station_id, r.reading_day, r.measured_at, r.region,
                     r.irradiance_w_m2, r.ambient_temp_c, r.cloud_factor) for r in source),
                   concurrency),
        write_rows(session, "daily_generation",
                   ("station_id", "reading_day", "region", "samples", "energy_kwh",
                    "mean_power_kw", "peak_power_kw"),
                   ((sid, DAY, rows[0].region, *power_summary_tuple(summarize_power(rows)))
                    for sid, rows in stations.items()), concurrency),
        write_rows(session, "regional_summary",
                   ("region", "reading_day", "station_count", "samples", "energy_kwh",
                    "mean_power_kw", "peak_power_kw"),
                   ((region, DAY, len({r.station_id for r in rows}),
                     *power_summary_tuple(summarize_power(rows))) for region, rows in regions.items()),
                   concurrency),
        write_rows(session, "readings_by_region_date",
                   ("region", "reading_day", "station_id", "measured_at",
                    "power_kw", "voltage_v", "current_a", "panel_temp_c"),
                   ((r.region, r.reading_day, r.station_id, r.measured_at, *power_fields(r))
                    for r in source), concurrency),
    ]

    station_query = session.prepare(
        f"SELECT {READING_FIELDS} FROM readings_by_station "
        "WHERE station_id=? AND measured_at>=? AND measured_at<?"
    )
    region_station_query = session.prepare(
        f"SELECT {READING_FIELDS} FROM readings_by_region_date "
        "WHERE region=? AND reading_day=? AND station_id=? AND measured_at>=? AND measured_at<?"
    )
    region_query = session.prepare(
        f"SELECT {READING_FIELDS} FROM readings_by_region_date WHERE region=? AND reading_day=?"
    )
    weather_query = session.prepare(
        "SELECT station_id, measured_at, region, irradiance_w_m2, ambient_temp_c, cloud_factor "
        "FROM weather_by_station WHERE station_id=? AND reading_day=?"
    )
    daily_query = session.prepare(
        "SELECT * FROM daily_generation WHERE station_id=? AND reading_day=?"
    )
    regional_summary_query = session.prepare(
        "SELECT * FROM regional_summary WHERE region=? AND reading_day=?"
    )
    full_station_count = session.prepare(
        "SELECT COUNT(*) AS row_count FROM readings_by_station WHERE station_id=?"
    )
    count_region = session.prepare(
        "SELECT COUNT(*) AS row_count FROM readings_by_region_date WHERE region=? AND reading_day=?"
    )

    def get_station(sid):
        return list(session.execute(station_query, (sid, START, END)))

    def get_region_station(region, sid):
        return list(session.execute(region_station_query, (region, DAY, sid, START, END)))

    def get_region(region):
        return list(session.execute(region_query, (region, DAY)))

    # Read actual DB rows and validate each table against the synthetic input.
    partition_rows, verified_stations, station_daily = [], {}, []
    weather_count = daily_count = station_count = region_reading_count = region_daily_count = 0

    print("\nVALIDATION")
    for sid, expected in stations.items():
        actual = get_station(sid)
        assert_equivalent(actual, expected, reading_signature, sid + " readings")
        require(actual[0].measured_at >= actual[-1].measured_at, sid + " DESC ordering")
        verified_stations[sid] = actual
        station_count += len(actual)
        full_count = session.execute(full_station_count, (sid,)).one().row_count
        partition_rows.append({"schema": "station_id", "partition": sid,
                               "rows_in_partition": full_count, "rows_for_test_day": len(actual)})
        weather = list(session.execute(weather_query, (sid, DAY)))
        assert_equivalent(weather, expected, weather_signature, sid + " weather")
        weather_count += len(weather)
        daily = list(session.execute(daily_query, (sid, DAY)))
        require(len(daily) == 1, sid + " missing daily aggregate")
        verify_aggregate(daily[0], summarize_power(actual), sid)
        require(daily[0].region == expected[0].region, sid + " wrong region")
        daily_count += 1
        station_daily.append({"station_id": sid, "region": daily[0].region,
                              **{k: getattr(daily[0], k) for k in summarize_power(actual)}})

    regional_daily = []
    for region, expected in regions.items():
        actual = get_region(region)
        assert_equivalent(actual, expected, reading_signature, region + " alternate readings")
        region_reading_count += len(actual)
        full_count = session.execute(count_region, (region, DAY)).one().row_count
        partition_rows.append({"schema": "region_date", "partition": f"{region}/{DAY}",
                               "rows_in_partition": full_count, "rows_for_test_day": len(actual)})
        aggregated = list(session.execute(regional_summary_query, (region, DAY)))
        require(len(aggregated) == 1, region + " missing regional aggregate")
        row = aggregated[0]
        require(row.station_count == len({r.station_id for r in actual}), region + " station count")
        verify_aggregate(row, summarize_power(actual), region)
        regional_daily.append({"region": region, "station_count": row.station_count,
                               **{k: getattr(row, k) for k in summarize_power(actual)}})
        region_daily_count += 1

    counts = {"readings_by_station": station_count, "weather_by_station": weather_count,
              "daily_generation": daily_count, "regional_summary": region_daily_count,
              "readings_by_region_date": region_reading_count}
    for table, actual in counts.items():
        target = next(item["rows"] for item in inserts if item["table"] == table)
        require(actual == target, f"{table}: {actual} != {target}")
        print(f"VERIFIED {table:26s} {actual:5d}/{target:5d}")
    print(f"TOTAL: {sum(counts.values())} verified rows (including denormalized copies)")

    sid = "SOLAR_KV_001"
    region = stations[sid][0].region
    region_station_ids = sorted({r.station_id for r in regions[region]})

    def station_fanout():
        result = []
        for station in region_station_ids:
            result.extend(get_station(station))
        return result

    trials, summaries = run_paired_benchmark(
        "one_station_day",
        [("station_id", 1, lambda: get_station(sid)),
         ("region_date", 1, lambda: get_region_station(region, sid))],
        stations[sid], repeats,
    )
    extra_trials, extra_summaries = run_paired_benchmark(
        "whole_region_day",
        [("station_id", len(region_station_ids), station_fanout),
         ("region_date", 1, lambda: get_region(region))],
        regions[region], repeats,
    )
    trials.extend(extra_trials)
    summaries.extend(extra_summaries)

    print("\nQUERY BENCHMARK (same result sets; full client-side retrieval)")
    for r in summaries:
        print(f"{r['workload']:18s} {r['schema']:11s} | queries={r['queries_per_trial']:2d} "
              f"| rows={r['returned_rows']:4d} | median={r['median_ms']:8.3f} ms "
              f"| p95={r['p95_ms']:8.3f} ms")
    print("\nPARTITIONS (actual row counts)")
    for schema in ("station_id", "region_date"):
        rows = [r for r in partition_rows if r["schema"] == schema]
        actual = [r["rows_in_partition"] for r in rows]
        print(f"{schema:11s} partitions={len(rows):2d} | min={min(actual)} "
              f"| median={median(actual):.0f} | max={max(actual)}")

    hourly = hourly_profile(verified_stations[sid])
    high = max(r["mean_power_kw"] for r in hourly)
    low = min(r["mean_power_kw"] for r in hourly)
    peak_hours = [r["hour_utc"] for r in hourly if r["mean_power_kw"] == high]
    min_hours = [r["hour_utc"] for r in hourly if r["mean_power_kw"] == low]
    print(f"\nDYNAMIC SUBVARIANT C | {sid} | {DAY} UTC")
    for item in hourly:
        print(f"{item['hour_utc']:02d}:00 | mean={item['mean_power_kw']:6.3f} kW "
              f"| max={item['max_power_kw']:6.3f} kW | samples={item['samples']}")
    print(f"Peak hourly mean: {high:.3f} kW at {', '.join(f'{h:02d}:00' for h in peak_hours)} UTC")
    print(f"Minimum hourly mean: {low:.3f} kW at {', '.join(f'{h:02d}:00' for h in min_hours)} UTC")
    print(f"Last 3 readings: {sid}")
    for item in verified_stations[sid][:3]:
        print(f"{item.measured_at.isoformat()}Z | power={item.power_kw:.3f} kW "
              f"| voltage={item.voltage_v:.2f} V | current={item.current_a:.3f} A "
              f"| panel temp={item.panel_temp_c:.2f} C")
    total = sum(r["energy_kwh"] for r in regional_daily)
    print("\nREGIONAL ENERGY (kWh)")
    for r in regional_daily:
        print(f"{r['region']:10s} | stations={r['station_count']:2d} "
              f"| energy={r['energy_kwh']:9.3f} kWh | mean power={r['mean_power_kw']:6.3f} kW")
    print(f"Total generated energy: {total:.3f} kWh")

    # Export only after all validations and repeated query tests have succeeded.
    RESULTS.mkdir(exist_ok=True)
    write_csv("insertion_summary.csv", inserts)
    write_csv("partition_rows.csv", partition_rows)
    write_csv("query_trials.csv", trials)
    write_csv("query_summary.csv", summaries)
    write_csv("hourly_power.csv", hourly)
    write_csv("daily_station.csv", station_daily)
    write_csv("daily_region.csv", regional_daily)
    summary = {
        "dataset_day_utc": DAY.isoformat(), "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "seed": SEED, "step_minutes": STEP_MINUTES, "stations": STATION_COUNT,
        "samples_per_station": SAMPLES_PER_STATION, "regions": list(REGIONS),
        "replication_factor": 1, "keyspace": KEYSPACE, "counts": counts,
        "verified_rows": sum(counts.values()), "all_rows_validated": True,
        "query_repeats": repeats, "comparison_station": sid, "comparison_region": region,
        "total_energy_kwh": total, "dynamic_peak_hourly_mean_kw": high,
        "dynamic_peak_hours_utc": peak_hours, "dynamic_min_hourly_mean_kw": low,
        "dynamic_min_hours_utc": min_hours,
    }
    (RESULTS / "run_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("\nSUCCESS: all five tables validated, query result sets equivalent.")
    print("Saved CSV and JSON files to results/.")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="cassandra")
    parser.add_argument("--port", type=int, default=9042)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--repeats", type=int, default=20)
    args = parser.parse_args()
    if not 1 <= args.concurrency <= 128 or args.repeats < 3:
        parser.error("use concurrency 1..128 and at least 3 repeats")

    from cassandra import ConsistencyLevel
    from cassandra.cluster import Cluster, EXEC_PROFILE_DEFAULT, ExecutionProfile
    from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy

    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="datacenter1")),
        consistency_level=ConsistencyLevel.LOCAL_ONE, request_timeout=30,
    )
    cluster = Cluster([args.host], port=args.port, connect_timeout=15,
                      execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    try:
        session = cluster.connect()
        server = session.execute(
            "SELECT cluster_name, release_version, data_center FROM system.local"
        ).one()
        print(f"CONNECTED: {server.cluster_name} | Cassandra {server.release_version} "
              f"| {server.data_center}")
        run(session, args.concurrency, args.repeats)
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
