"""Recoverable educational 2PC with durable coordinator decision in Cassandra.

Both participants are logical Cassandra tables, not independent XA databases.
Only COMMITTED transaction_log rows are considered visible by the lab reader.
The logged batch has eventual all-or-none semantics, not cross-partition isolation.
"""
from datetime import datetime, timezone
import json
import math


KEYSPACE = "solar_lr04_shmahailo"
PHASES = {"PREPARING": (1, "PREPARE_STARTED"),
          "PREPARED": (2, "PREPARED"),
          "COMMIT_DECIDED": (3, "COMMIT_DECIDED"),
          "COMMITTED": (4, "COMMITTED"),
          "ABORTED": (5, "ABORTED")}


def utc(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def now():
    return datetime.now(timezone.utc)


def canonical(payload):
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def votes(p, reject_daily=False):
    """Participant 1 validates session; participant 2 validates daily contribution."""
    try:
        count = p["event_count"]
        duration = p["duration_seconds"]
        lo, hi, avg, energy = [p[f] for f in ("min_power_w","max_power_w","avg_power_w","total_energy_wh")]
        identity = f"{p['run_id']}|{p['device_id']}|{p['start_ms']}|{p['end_ms']}"
        one = (
            p["session_id"] == identity and p["run_id"] and p["device_id"]
            and type(count) is int and count > 0
            and type(duration) is int and duration >= 0
            and p["start_ms"] <= p["end_ms"]
            and duration == (p["end_ms"] - p["start_ms"]) // 1000
            and all(math.isfinite(x) for x in (lo, hi, avg, energy))
            and 0 <= lo <= avg <= hi <= 2000 and energy >= 0
            and math.isclose(energy, avg*count*30/3600, rel_tol=1e-10, abs_tol=1e-9)
        )
        # Lab data are within one UTC day. Cross-midnight window is rejected,
        # since an accurate day split requires individual event contributions.
        two = (one and utc(p["start_ms"]).date() == utc(p["end_ms"]).date()
               and not reject_daily)
        return bool(one), bool(two)
    except (KeyError, TypeError, ValueError, OverflowError):
        return False, False


class Coordinator:
    """Single active coordinator; durable CAS decisions + idempotent participant writes."""
    def __init__(self, store):
        self.store = store

    def execute(self, payload, reject_daily=False, crash=lambda phase: None):
        run, tx = payload["run_id"], payload["session_id"]
        body = canonical(payload)
        state, created = self.store.begin(run, tx, body)
        if state["payload"] != body:
            raise ValueError(f"Conflicting payload for transaction {tx}")
        initial = state["status"]
        if initial == "PREPARING":
            self.store.audit(run, tx, "PREPARING", "Prepare request for session_summaries + daily_stats")
            one, two = votes(payload, reject_daily)
            target = "PREPARED" if one and two else "ABORTED"
            self.store.transition(run, tx, "PREPARING", target, one, two)
            initial = target
        if initial == "ABORTED":
            self.store.audit(run, tx, "ABORTED", "One or both participants voted NO; no data mutations")
            return "ABORTED", created
        if initial == "PREPARED":
            self.store.audit(run, tx, "PREPARED", "Participant 1 YES; participant 2 YES")
            crash("after_prepare")
            self.store.transition(run, tx, "PREPARED", "COMMIT_DECIDED", True, True)
            initial = "COMMIT_DECIDED"
        if initial == "COMMIT_DECIDED":
            self.store.audit(run, tx, "COMMIT_DECIDED", "Durable COMMIT decision; redo required on recovery")
            crash("after_decision")
            self.store.apply(payload)
            crash("after_batch")
            self.store.transition(run, tx, "COMMIT_DECIDED", "COMMITTED", True, True)
            initial = "COMMITTED"
        if initial == "COMMITTED":
            self.store.audit(run, tx, "COMMITTED", "Both participant mutations acknowledged")
            return "COMMITTED", created
        raise RuntimeError(f"Unknown transaction state {initial}")


class CassandraStore:
    def __init__(self, host="cassandra"):
        from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
        from cassandra import ConsistencyLevel
        from cassandra.policies import DCAwareRoundRobinPolicy
        profile = ExecutionProfile(load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1"),
                                   consistency_level=ConsistencyLevel.LOCAL_ONE,
                                   serial_consistency_level=ConsistencyLevel.LOCAL_SERIAL,
                                   request_timeout=30)
        self.cluster = Cluster([host], execution_profiles={EXEC_PROFILE_DEFAULT: profile})
        self.db = self.cluster.connect(KEYSPACE)
        queries = {
            "begin": """INSERT INTO transaction_log
                (run_id, transaction_id, status, participant_one_ready, participant_two_ready, payload, updated_at)
                VALUES (?, ?, 'PREPARING', false, false, ?, ?) IF NOT EXISTS""",
            "get": "SELECT * FROM transaction_log WHERE run_id=? AND transaction_id=?",
            "transition": """UPDATE transaction_log SET status=?,participant_one_ready=?,
                participant_two_ready=?,updated_at=? WHERE run_id=? AND transaction_id=? IF status=?""",
            "audit": """INSERT INTO transaction_events
                (run_id,transaction_id,sequence,phase,detail,created_at)
                VALUES (?,?,?,?,?,?) IF NOT EXISTS""",
            "session": """INSERT INTO session_summaries
                (run_id,device_id,session_start,session_end,duration_seconds,event_count,total_energy_wh,
                 avg_power_w,min_power_w,max_power_w) VALUES (?,?,?,?,?,?,?,?,?,?)""",
            "daily": """INSERT INTO daily_stats
                (run_id,device_id,event_day,session_id,event_count,total_energy_wh) VALUES (?,?,?,?,?,?)""",
            "anomaly": """INSERT INTO anomalies (run_id,device_id,event_time,event_id,rule,details)
                VALUES (?,?,?,?,?,?)""",
            "sessions": "SELECT * FROM session_summaries WHERE run_id=? AND device_id=?",
            "days": "SELECT * FROM daily_stats WHERE run_id=? AND device_id=? AND event_day=?",
            "anomalies": "SELECT * FROM anomalies WHERE run_id=? AND device_id=?",
            "logs": "SELECT * FROM transaction_log WHERE run_id=?",
            "events": "SELECT * FROM transaction_events WHERE run_id=? AND transaction_id=?",
        }
        self.q = {key: self.db.prepare(value) for key, value in queries.items()}

    def close(self):
        self.cluster.shutdown()

    def get(self, run, tx):
        row = self.db.execute(self.q["get"], (run, tx)).one()
        return row._asdict() if row is not None else None

    def begin(self, run, tx, body):
        result = self.db.execute(self.q["begin"], (run, tx, body, now())).one()
        created = result.applied
        state = self.get(run, tx)
        if state is None:
            raise RuntimeError("Coordinator row missing after insert")
        return state, created

    def transition(self, run, tx, previous, target, one, two):
        result = self.db.execute(self.q["transition"], (target, one, two, now(), run, tx, previous)).one()
        if not result.applied:
            raise RuntimeError(f"Concurrent transition or unexpected state for {tx}; stop and recover")

    def audit(self, run, tx, state, detail):
        seq, phase = PHASES[state]
        self.db.execute(self.q["audit"], (run, tx, seq, phase, detail, now()))

    def apply(self, p):
        from cassandra.query import BatchStatement, BatchType
        from cassandra import ConsistencyLevel
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.LOCAL_ONE)
        batch.add(self.q["session"], (p["run_id"], p["device_id"], utc(p["start_ms"]), utc(p["end_ms"]),
                  p["duration_seconds"], p["event_count"], p["total_energy_wh"], p["avg_power_w"],
                  p["min_power_w"], p["max_power_w"]))
        batch.add(self.q["daily"], (p["run_id"], p["device_id"], utc(p["start_ms"]).date(),
                  p["session_id"], p["event_count"], p["total_energy_wh"]))
        self.db.execute(batch)

    def put_anomaly(self, p):
        self.db.execute(self.q["anomaly"], (p["run_id"],p["device_id"],utc(p["event_ms"]),
                        p["event_id"],p["rule"],canonical(p)))

    def rows(self, name, args):
        return list(self.db.execute(self.q[name], args))
