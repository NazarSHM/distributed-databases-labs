"""Consume committed Kafka results into Cassandra, acknowledge only after storage."""
import argparse
import csv
import json
import math
import time
import uuid
from collections import defaultdict
from datetime import timezone
from pathlib import Path
from solar_data import SESSIONS, ANOMALIES, check_summary
from two_phase_shmahailo import CassandraStore, Coordinator, utc


def dump_csv(path, rows):
    if not rows:
        raise AssertionError(f"Empty result: {path}")
    with path.open("w", newline="", encoding="utf-8") as f:
        writer=csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def ms(timestamp):
    if timestamp.tzinfo is None:
        timestamp=timestamp.replace(tzinfo=timezone.utc)
    return round(timestamp.timestamp()*1000)


def verify_cassandra(store, reference, results):
    run=reference["run_id"]
    expected={s["session_id"]:s for s in reference["sessions"]}
    expected_by_panel=defaultdict(list)
    for s in expected.values():
        expected_by_panel[s["device_id"]].append(s)
    target_alerts=set(reference["anomaly_keys"])
    summaries, contributions, alerts, daily_totals=[],[],[],[]
    logs=store.rows("logs",(run,))
    if len(logs)!=len(expected):
        raise AssertionError(f"Wrong number of tx logs: {len(logs)}")
    audit=[]
    for row in logs:
        if row.transaction_id not in expected or row.status!="COMMITTED" or not row.participant_one_ready or not row.participant_two_ready:
            raise AssertionError(f"Wrong coordinator log: {row}")
        check_summary(expected[row.transaction_id],json.loads(row.payload))
        phases=store.rows("events",(run,row.transaction_id))
        if [r.phase for r in phases] != ["PREPARE_STARTED","PREPARED","COMMIT_DECIDED","COMMITTED"]:
            raise AssertionError(f"Wrong 2PC phases: {row.transaction_id}")
        audit.extend({"run_id":run,"transaction_id":row.transaction_id,"sequence":r.sequence,
                      "phase":r.phase,"detail":r.detail,"created_at":str(r.created_at)} for r in phases)

    for device, exp in sorted(expected_by_panel.items()):
        panel_expected={s["session_id"]:s for s in exp}
        panel_rows=store.rows("sessions",(run,device))
        if len(panel_rows)!=len(exp):
            raise AssertionError(f"Wrong count of sessions {device}: {len(panel_rows)}")
        for r in panel_rows:
            start,end=ms(r.session_start),ms(r.session_end)
            ident=f"{run}|{device}|{start}|{end}"
            actual={"run_id":run,"device_id":device,"session_id":ident,"start_ms":start,"end_ms":end,
                    "duration_seconds":r.duration_seconds,"event_count":r.event_count,
                    "total_energy_wh":r.total_energy_wh,"avg_power_w":r.avg_power_w,
                    "min_power_w":r.min_power_w,"max_power_w":r.max_power_w}
            check_summary(panel_expected[ident],actual)
            summaries.append(actual)
        days={utc(s["start_ms"]).date() for s in exp}
        for day in days:
            target={s["session_id"]:s for s in exp if utc(s["start_ms"]).date()==day}
            rows=store.rows("days",(run,device,day))
            if len(rows)!=len(target) or {r.session_id for r in rows}!=set(target):
                raise AssertionError(f"Wrong daily contributions: {device}")
            for r in rows:
                s=target[r.session_id]
                if r.event_count!=s["event_count"] or not math.isclose(r.total_energy_wh,s["total_energy_wh"],rel_tol=1e-10):
                    raise AssertionError(f"Wrong daily contribution {r.session_id}")
                contributions.append({"run_id":run,"device_id":device,"event_day":str(day),"session_id":r.session_id,
                                      "event_count":r.event_count,"total_energy_wh":r.total_energy_wh})
            daily_totals.append({"run_id":run,"device_id":device,"event_day":str(day),
                                "sessions":len(rows),"event_count":sum(r.event_count for r in rows),
                                "total_energy_wh":sum(r.total_energy_wh for r in rows)})
        for r in store.rows("anomalies",(run,device)):
            data=json.loads(r.details)
            key=f"{run}|{device}|{r.event_id}|{r.rule}"
            if key not in target_alerts or data["rule"]!=r.rule or data["event_ms"]!=ms(r.event_time):
                raise AssertionError(f"Wrong anomaly {key}")
            alerts.append({"run_id":run,"device_id":device,"event_id":r.event_id,"rule":r.rule,
                           "event_ms":data["event_ms"],"power_w":data["power_w"],
                           "temperature_c":data["temperature_c"],"irradiance_w_m2":data["irradiance_w_m2"],
                           "efficiency_pct":data["efficiency_pct"]})
    if len(summaries)!=1000 or len(contributions)!=1000 or len(daily_totals)!=500 or len(alerts)!=len(target_alerts):
        raise AssertionError("Final cardinalities differ")
    if {f"{run}|{a['device_id']}|{a['event_id']}|{a['rule']}" for a in alerts}!=target_alerts:
        raise AssertionError("Missing or repeated anomaly")
    energy=sum(s["total_energy_wh"] for s in summaries)
    if not math.isclose(energy,sum(d["total_energy_wh"] for d in daily_totals),rel_tol=1e-10):
        raise AssertionError("Daily energy differs from sessions")
    dump_csv(results/"cassandra_sessions.csv",summaries)
    dump_csv(results/"cassandra_daily_contributions.csv",contributions)
    dump_csv(results/"cassandra_daily_totals.csv",daily_totals)
    dump_csv(results/"cassandra_anomalies.csv",alerts)
    dump_csv(results/"transaction_events.csv",audit)
    dump_csv(results/"transaction_log.csv",[{"run_id":r.run_id,"transaction_id":r.transaction_id,
             "status":r.status,"participant_one_ready":r.participant_one_ready,
             "participant_two_ready":r.participant_two_ready,"updated_at":str(r.updated_at)} for r in logs])
    return {"sessions":len(summaries),"daily_contributions":len(contributions),"daily_totals":len(daily_totals),
            "anomalies":len(alerts),"committed_transactions":len(logs),"phase_records":len(audit),
            "event_count":sum(s["event_count"] for s in summaries),"total_energy_wh":energy}


def main():
    from confluent_kafka import Consumer
    ap=argparse.ArgumentParser()
    ap.add_argument("--bootstrap",default="kafka:29092")
    ap.add_argument("--cassandra",default="cassandra")
    ap.add_argument("--replay",action="store_true",help="Require zero newly created transactions")
    args=ap.parse_args()
    results=Path("results")
    reference=json.loads((results/"stream_expected.json").read_text(encoding="utf-8"))
    run=reference["run_id"]
    expected={s["session_id"]:s for s in reference["sessions"]}
    wanted=set(reference["anomaly_keys"])
    completed=set()
    seen_anomalies=set()
    new_count=0
    store=CassandraStore(args.cassandra)
    coordinator=Coordinator(store)
    consumer=Consumer({"bootstrap.servers":args.bootstrap,
                       "client.id":"cassandra-sink-shmahailo-lr04",
                       "group.id":"solar-cassandra-sink-shmahailo-"+uuid.uuid4().hex[:12],
                       "auto.offset.reset":"earliest","enable.auto.commit":False,
                       "isolation.level":"read_committed","max.poll.interval.ms":900000})
    consumer.subscribe([SESSIONS,ANOMALIES])
    start=last=time.monotonic()
    try:
        while len(completed)<len(expected) or seen_anomalies!=wanted:
            msg=consumer.poll(1)
            if msg is None:
                if time.monotonic()-last>90:
                    raise TimeoutError(f"Timed out: sessions={len(completed)}, anomalies={len(seen_anomalies)}")
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            event=json.loads(msg.value())
            if event.get("run_id")!=run:
                consumer.commit(message=msg,asynchronous=False)
                continue
            last=time.monotonic()
            key=msg.key().decode()
            if msg.topic()==SESSIONS:
                check_summary(expected[key],event)
                status,created=coordinator.execute(event)
                if status!="COMMITTED":
                    raise RuntimeError(f"Unexpected abort {key}")
                if created:
                    new_count+=1
                completed.add(key)
                if len(completed)%100==0:
                    print(f"2PC: {len(completed)}/{len(expected)} committed; newly_created={new_count}",flush=True)
            else:
                if key not in wanted:
                    raise ValueError(f"Unexpected anomaly {key}")
                store.put_anomaly(event)
                seen_anomalies.add(key)
            # Only advance Kafka offset after durable commit or idempotent anomaly write.
            consumer.commit(message=msg,asynchronous=False)
        elapsed=time.monotonic()-start
        if args.replay and new_count != 0:
            raise AssertionError(f"Replay unexpectedly created {new_count} transactions")
        print("Kafka delivery completed; validating Cassandra rows and audit log",flush=True)
        summary=verify_cassandra(store,reference,results)
        summary.update({"run_id":run,"new_transactions":new_count,"reused_transactions":len(completed)-new_count,
                        "sink_elapsed_s":elapsed,"session_throughput_per_s":len(completed)/elapsed,
                        "replay":args.replay})
        path=results/("cassandra_replay.json" if args.replay else "cassandra_sink.json")
        path.write_text(json.dumps(summary,indent=2),encoding="utf-8")
        print(json.dumps(summary,indent=2),flush=True)
        print("SUCCESS: verified Cassandra session, daily contribution, anomaly, coordinator and phase rows.")
    finally:
        consumer.close()
        store.close()


if __name__=="__main__":
    main()
