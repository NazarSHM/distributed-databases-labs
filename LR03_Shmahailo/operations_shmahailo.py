"""Operational subvariant: CL, cross-DC verification, TTL, backup and restore."""
from __future__ import annotations

import argparse
import hashlib
import json
import random
import time
import uuid
from datetime import datetime
from pathlib import Path

from benchmark_shmahailo import (
    BASE_KEYSPACE as BASE, FIELDS, ROOT, atomic_csv, metrics, new_session,
)
from solar_model import SEED, START_DAY, generate_day, device_id

OPS = "solar_lr03_ops_shmahailo"
OUT = ROOT / "results"
REPL = "{'class':'NetworkTopologyStrategy','datacenter1':2,'datacenter2':1}"
READ_LEVELS = ("ONE", "LOCAL_ONE", "QUORUM", "LOCAL_QUORUM", "ALL")
WRITE_LEVELS = READ_LEVELS + ("EACH_QUORUM",)


def cl(name):
    from cassandra import ConsistencyLevel
    return getattr(ConsistencyLevel, name)


def execute(session, prepared, values, level):
    bound = prepared.bind(values)
    bound.consistency_level = cl(level)
    return session.execute(bound)


def connect_dc2(host):
    from cassandra import ConsistencyLevel
    from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
    from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
    from cassandra.query import tuple_factory
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="datacenter2")),
        consistency_level=ConsistencyLevel.LOCAL_ONE,
        request_timeout=30, row_factory=tuple_factory,
    )
    cluster = Cluster([host], execution_profiles={EXEC_PROFILE_DEFAULT: profile}, connect_timeout=15)
    return cluster, cluster.connect()


def create_ops(session):
    statements = [
        f"CREATE KEYSPACE IF NOT EXISTS {OPS} WITH replication={REPL}",
        f"CREATE TABLE IF NOT EXISTS {OPS}.consistency_probe (id text PRIMARY KEY, payload text)",
        f"CREATE TABLE IF NOT EXISTS {OPS}.ttl_probe (id text PRIMARY KEY, payload text)",
        f"""CREATE TABLE IF NOT EXISTS {OPS}.restored_daily (
            restore_id text, device_id text, bucket_date date, measured_at timestamp,
            region text, power_kw double, irradiance_w_m2 double, cloud_factor double,
            panel_tilt_deg int, efficiency_pct double, voltage_v double, current_a double,
            panel_temp_c double, weather_state text,
            PRIMARY KEY ((restore_id, device_id, bucket_date), measured_at)
        ) WITH CLUSTERING ORDER BY (measured_at DESC)""",
    ]
    for q in statements:
        session.execute(q)


def consistency_experiment(session, iterations):
    insert = session.prepare(f"INSERT INTO {OPS}.consistency_probe (id,payload) VALUES (?,?)")
    select = session.prepare(f"SELECT payload FROM {OPS}.consistency_probe WHERE id=?")
    run = uuid.uuid4().hex
    payload = "solar-replication-probe"
    # Separate already-ALL-durable marker for the read benchmark, isolating read CL.
    stable = run + "-read"
    execute(session, insert, (stable, payload), "ALL")
    rng = random.Random(SEED + 501)
    trials = []
    for i in range(-2, iterations):
        jobs = [("write", level) for level in WRITE_LEVELS] + [("read", level) for level in READ_LEVELS]
        rng.shuffle(jobs)
        for action, level in jobs:
            key = f"{run}-{level}-{i}"
            if action == "write":
                t0 = time.perf_counter()
                execute(session, insert, (key, payload), level)
                elapsed = (time.perf_counter() - t0) * 1000
                # Acknowledgement at selected CL, then untimed ALL visibility check.
                row = execute(session, select, (key,), "ALL").one()
            else:
                t0 = time.perf_counter()
                row = execute(session, select, (stable,), level).one()
                elapsed = (time.perf_counter() - t0) * 1000
            if row != (payload,):
                raise AssertionError(f"visibility mismatch {action} {level}: {row}")
            if i >= 0:
                trials.append({"operation": action, "consistency_level": level,
                               "iteration": i+1, "verified": True, "latency_ms": round(elapsed, 6)})
    atomic_csv(OUT / "consistency_trials.csv", trials)
    summary = []
    for action, levels in (("write", WRITE_LEVELS), ("read", READ_LEVELS)):
        for level in levels:
            rows = [r for r in trials if r["operation"] == action and r["consistency_level"] == level]
            m = metrics([r["latency_ms"] for r in rows])
            summary.append({"operation": action, "consistency_level": level,
                            "iterations": len(rows), "verified": len(rows), **m})
            print(f"CONSISTENCY {action:5} {level:13} p50={m['p50_ms']:.3f} "
                  f"p95={m['p95_ms']:.3f} ms | verified {len(rows)}/{len(rows)}", flush=True)
    atomic_csv(OUT / "consistency_summary.csv", summary)
    return stable, payload


def rows_jsonl(rows):
    """Canonical representation (UTC naive ISO-8601), stable across CQL reads."""
    return ("".join(json.dumps([r[0].isoformat(), *r[1:]], ensure_ascii=False,
                               separators=(",", ":"), allow_nan=False) + "\n" for r in rows)).encode("utf-8")


def logical_backup_restore(session):
    number, day = 1, START_DAY
    dev = device_id(number)
    query = session.prepare(f"SELECT {','.join(FIELDS)} FROM {BASE}.telemetry_daily "
                            "WHERE device_id=? AND bucket_date=?")
    source = sorted(execute(session, query, (dev, day), "ALL"), reverse=True)
    expected = [(r.measured_at,) + r.payload() for r in reversed(generate_day(number, day))]
    if source != expected or len(source) != 720:
        raise AssertionError("backup source is not the expected complete day")
    saved = rows_jsonl(source)
    backup_path = OUT / "logical_backup_daily.jsonl"
    # This is a portable logical backup of one full partition, not the whole DB.
    backup_path.write_bytes(saved)
    digest = hashlib.sha256(saved).hexdigest()
    verify_bytes = backup_path.read_bytes()
    if hashlib.sha256(verify_bytes).hexdigest() != digest:
        raise RuntimeError("backup checksum mismatch")
    # Recover independently from the saved file (not from source list).
    loaded = []
    for line in verify_bytes.decode().splitlines():
        obj = json.loads(line)
        loaded.append((datetime.fromisoformat(obj[0]), *obj[1:]))
    restore_id = uuid.uuid4().hex
    fields = ("restore_id", "device_id", "bucket_date") + FIELDS
    p = session.prepare(f"INSERT INTO {OPS}.restored_daily ({','.join(fields)}) "
                        f"VALUES ({','.join('?' for _ in fields)})")
    q = session.prepare(f"SELECT {','.join(FIELDS)} FROM {OPS}.restored_daily "
                        "WHERE restore_id=? AND device_id=? AND bucket_date=?")
    restore_key = (restore_id, dev, day)
    if list(execute(session, q, restore_key, "ALL")):
        raise RuntimeError("restore target must be an empty partition")
    from cassandra.query import BatchStatement, BatchType
    begin = time.perf_counter()
    for i in range(0, len(loaded), 30):
        batch = BatchStatement(batch_type=BatchType.UNLOGGED, consistency_level=cl("ALL"))
        for r in loaded[i:i+30]:
            batch.add(p, restore_key + r)
        session.execute(batch)
    recovered = sorted(execute(session, q, restore_key, "ALL"), reverse=True)
    recovered_hash = hashlib.sha256(rows_jsonl(recovered)).hexdigest()
    if recovered != source or recovered_hash != digest:
        raise AssertionError("restored partition is not identical to backup")
    result = {"source": f"{BASE}.telemetry_daily", "device_id": dev, "day": day.isoformat(),
              "backup_file": backup_path.name, "backup_rows": len(source),
              "backup_bytes": len(saved), "backup_sha256": digest,
              "restore_target": f"{OPS}.restored_daily", "restore_id": restore_id,
              "restored_rows": len(recovered), "restore_sha256": recovered_hash,
              "elapsed_s_including_verification": round(time.perf_counter()-begin, 6),
              "verified": True, "scope": "one complete source partition (720 rows), logical restore"}
    (OUT / "backup_restore.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f"BACKUP AND RESTORE: {len(source)}/{len(recovered)} exact records | SHA256 {digest}", flush=True)
    return result


def replication_experiment(remote_host, stable, payload, backup):
    # A separate DC-aware connection with only the remote DC in its local hosts.
    cluster, session = connect_dc2(remote_host)
    try:
        local = session.execute("SELECT data_center, rack, host_id FROM system.local").one()
        if local[0] != "datacenter2":
            raise RuntimeError(f"unexpected remote connection: {local}")
        p = session.prepare(f"SELECT payload FROM {OPS}.consistency_probe WHERE id=?")
        if execute(session, p, (stable,), "LOCAL_ONE").one() != (payload,):
            raise AssertionError("ALL-written marker not visible in DC2")
        q = session.prepare(f"SELECT {','.join(FIELDS)} FROM {OPS}.restored_daily "
                            "WHERE restore_id=? AND device_id=? AND bucket_date=?")
        day = datetime.fromisoformat(backup["day"]).date()
        rows = sorted(execute(session, q, (backup["restore_id"], backup["device_id"], day),
                              "LOCAL_ONE"), reverse=True)
        digest = hashlib.sha256(rows_jsonl(rows)).hexdigest()
        if digest != backup["backup_sha256"] or len(rows) != backup["backup_rows"]:
            raise AssertionError("restored records not equal in remote DC")
        # Also compare a full primary-table partition (not merely newly created probe).
        original = session.prepare(f"SELECT {','.join(FIELDS)} FROM {BASE}.telemetry_daily "
                                   "WHERE device_id=? AND bucket_date=?")
        source = sorted(execute(session, original, (backup["device_id"], day), "LOCAL_ONE"),
                        reverse=True)
        if rows_jsonl(source) != rows_jsonl(rows):
            raise AssertionError("original telemetry differs in DC2")
        evidence = {"datacenter": local[0], "rack": local[1], "host_id": str(local[2]),
                    "read_consistency": "LOCAL_ONE", "marker": stable,
                    "marker_verified": True, "restore_rows": len(rows),
                    "original_rows": len(source), "sha256": digest,
                    "matches_original_and_backup": True}
        (OUT / "replication_dc2.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
        print(f"DC2 REPLICA VERIFIED: {local[0]}/{local[1]} | "
              f"marker + {len(rows)} restored and {len(source)} original rows | matching SHA256", flush=True)
    finally:
        cluster.shutdown()


def ttl_experiment(session):
    key, payload, ttl = uuid.uuid4().hex, "ttl-probe", 10
    insert = session.prepare(f"INSERT INTO {OPS}.ttl_probe (id,payload) VALUES (?,?) USING TTL ?")
    select = session.prepare(f"SELECT payload,TTL(payload) FROM {OPS}.ttl_probe WHERE id=?")
    execute(session, insert, (key, payload, ttl), "ALL")
    row = execute(session, select, (key,), "ALL").one()
    if not row or row[0] != payload or not 0 < row[1] <= ttl:
        raise AssertionError(f"TTL initial state {row}")
    before = row[1]
    deadline = time.monotonic() + ttl + 10
    while time.monotonic() < deadline:
        time.sleep(2)
        row = execute(session, select, (key,), "ALL").one()
        if row is None:
            break
    if row is not None:
        raise AssertionError(f"TTL entry still exists: {row}")
    evidence = {"configured_ttl_s": ttl, "initial_remaining_ttl_s": before,
                "after_expiry_row": None, "expired": True,
                "table": f"{OPS}.ttl_probe"}
    (OUT / "ttl_probe.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print(f"TTL VERIFIED: initial {before}s, row absent after expiry", flush=True)


def outage_experiment(session):
    """Optional: run only when cassandra3 (remote DC) is intentionally stopped."""
    from cassandra import Unavailable, WriteTimeout
    insert = session.prepare(f"INSERT INTO {OPS}.consistency_probe (id,payload) VALUES (?,?)")
    select = session.prepare(f"SELECT payload FROM {OPS}.consistency_probe WHERE id=?")
    key = "outage-" + uuid.uuid4().hex
    execute(session, insert, (key, "local-quorum-during-dc2-stop"), "LOCAL_QUORUM")
    if execute(session, select, (key,), "LOCAL_QUORUM").one() != ("local-quorum-during-dc2-stop",):
        raise AssertionError("LOCAL_QUORUM not visible")
    failure = None
    try:
        execute(session, insert, (key + "-all", "all-probe"), "ALL")
    except (Unavailable, WriteTimeout) as e:
        failure = type(e).__name__
    if failure is None:
        raise RuntimeError("ALL succeeded: remote node may not have been stopped")
    result = {"marker": key, "local_quorum_write_and_read": "SUCCESS", "all_write": failure,
              "scope": "isolated probe; datacenter2 should be stopped"}
    (OUT / "outage_probe.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f"OUTAGE VERIFIED: LOCAL_QUORUM succeeded; ALL returned {failure}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="cassandra1")
    parser.add_argument("--remote", default="cassandra3")
    parser.add_argument("--iterations", type=int, default=50)
    parser.add_argument("--stage", choices=("all", "outage"), default="all")
    args = parser.parse_args()
    if not 1 <= args.iterations <= 100:
        parser.error("iterations must be 1..100")
    OUT.mkdir(exist_ok=True)
    cluster, session = new_session(args.host)
    try:
        create_ops(session)
        if args.stage == "outage":
            outage_experiment(session)
        else:
            marker, payload = consistency_experiment(session, args.iterations)
            backup = logical_backup_restore(session)
            replication_experiment(args.remote, marker, payload, backup)
            ttl_experiment(session)
            print("SUCCESS: consistency levels, backup/restore, remote DC replication, TTL.", flush=True)
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
