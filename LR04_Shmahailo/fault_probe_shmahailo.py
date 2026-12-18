"""Actual abrupt coordinator-process loss in isolated Cassandra test transactions."""
import argparse
import json
import os
import subprocess
import sys
import uuid
from pathlib import Path
from two_phase_shmahailo import CassandraStore, Coordinator, utc


def make_probe(reference, run, label):
    p=dict(reference["sessions"][0])
    p["run_id"]=run
    p["device_id"]="PROBE_"+label.upper()
    p["session_id"]=f"{run}|{p['device_id']}|{p['start_ms']}|{p['end_ms']}"
    return p


def check_rows(store, p, num):
    run, device=p["run_id"],p["device_id"]
    sessions=store.rows("sessions",(run,device))
    daily=store.rows("days",(run,device,utc(p["start_ms"]).date()))
    if len(sessions)!=num or len(daily)!=num:
        raise AssertionError(f"expected {num}/{num} rows, got {len(sessions)}/{len(daily)}")
    if num:
        if (sessions[0].event_count!=p["event_count"] or daily[0].session_id!=p["session_id"]
            or abs(sessions[0].total_energy_wh-p["total_energy_wh"])>1e-9
            or abs(daily[0].total_energy_wh-p["total_energy_wh"])>1e-9):
            raise AssertionError("Invalid probe data")
    return len(sessions),len(daily)


def child():
    # Payload is an argument to this child process, not a file to be rewritten.
    p=json.loads(sys.argv[2])
    phase=sys.argv[3]
    host=sys.argv[4]
    store=CassandraStore(host)
    def crash(where):
        if where==phase:
            print(f"INJECTED PROCESS EXIT 73 at {where}",flush=True)
            os._exit(73)
    try:
        Coordinator(store).execute(p,crash=crash)
    finally:
        store.close()
    raise AssertionError("Fault was not injected")


def main():
    if len(sys.argv)>1 and sys.argv[1]=="--child":
        child()
        return
    ap=argparse.ArgumentParser()
    ap.add_argument("--cassandra",default="cassandra")
    args=ap.parse_args()
    ref=json.loads(Path("results/stream_expected.json").read_text(encoding="utf-8"))
    run=f"fault-{ref['run_id'][:8]}-{uuid.uuid4().hex[:8]}"
    store=CassandraStore(args.cassandra)
    coordinator=Coordinator(store)
    records=[]
    try:
        # A participant votes NO before any business table mutation.
        p=make_probe(ref,run,"abort")
        status,_=coordinator.execute(p,reject_daily=True)
        assert status=="ABORTED"
        one,two=check_rows(store,p,0)
        log=store.get(run,p["session_id"])
        assert log["participant_one_ready"] and not log["participant_two_ready"]
        phases=[r.phase for r in store.rows("events",(run,p["session_id"]))]
        assert phases==["PREPARE_STARTED","ABORTED"]
        records.append({"case":"participant_no","before":status,"after":status,"sessions_before":one,
                        "daily_before":two,"sessions_after":one,"daily_after":two,
                        "phases":phases,"result":"PASS"})
        print("PASS: participant NO -> ABORTED, 0 session rows and 0 daily contributions",flush=True)
        for phase,before,rows in [("after_prepare","PREPARED",0),
                                  ("after_decision","COMMIT_DECIDED",0),
                                  ("after_batch","COMMIT_DECIDED",1)]:
            p=make_probe(ref,run,phase)
            call=subprocess.run([sys.executable,__file__,"--child",json.dumps(p),phase,args.cassandra],
                                timeout=120,check=False)
            if call.returncode!=73:
                raise RuntimeError(f"Child exit={call.returncode}, expected 73")
            # This is a separate process, reading persistent Cassandra state.
            initial=store.get(run,p["session_id"])["status"]
            if initial!=before:
                raise AssertionError(f"Wrong pre-recovery state {initial}")
            a,b=check_rows(store,p,rows)
            status,new=coordinator.execute(p)
            assert status=="COMMITTED" and not new
            c,d=check_rows(store,p,1)
            assert coordinator.execute(p)==("COMMITTED",False)
            check_rows(store,p,1)
            phases=[r.phase for r in store.rows("events",(run,p["session_id"]))]
            assert phases==["PREPARE_STARTED","PREPARED","COMMIT_DECIDED","COMMITTED"]
            records.append({"case":phase,"process_exit_code":call.returncode,"before":initial,"after":status,
                            "sessions_before":a,"daily_before":b,"sessions_after":c,"daily_after":d,
                            "phases":phases,"result":"PASS"})
            print(f"PASS: {phase} -> {initial} -> {status}; rows {a}/{b} before, {c}/{d} after",flush=True)
        output={"run_id":run,"tests":records,"passed":len(records),"failed":0}
        Path("results/fault_probes.json").write_text(json.dumps(output,indent=2),encoding="utf-8")
        print("SUCCESS: 4/4 physical-process/prepare vote experiments passed.")
    finally:
        store.close()


if __name__=="__main__":
    main()
