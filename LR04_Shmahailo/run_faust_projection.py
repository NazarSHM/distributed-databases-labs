"""Replay CDC-style verified final Cassandra sessions through a real Faust Table.
The source is the persisted export of the read_committed stream, not raw telemetry.
"""
import csv
import json
import math
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


def main():
    directory=Path("results")
    with (directory/"cassandra_sessions.csv").open(newline="",encoding="utf-8-sig") as file:
        sessions=list(csv.DictReader(file))
    with (directory/"cassandra_daily_totals.csv").open(newline="",encoding="utf-8-sig") as file:
        expected={r["device_id"]:r for r in csv.DictReader(file)}
    run=sessions[0]["run_id"]
    assert len(sessions)==1000 and len(expected)==500
    assert all(r["run_id"]==run for r in sessions+list(expected.values()))
    tag=uuid.uuid4().hex[:12]
    name="solar-faust-sessions-shmahailo-"+tag
    admin=AdminClient({"bootstrap.servers":"kafka:29092"})
    admin.create_topics([NewTopic(name,1,1)])[name].result(30)
    producer=Producer({"bootstrap.servers":"kafka:29092","client.id":"faust-replay-shmahailo",
                       "enable.idempotence":True,"acks":"all"})
    failures=[]
    def ack(err,msg):
        if err: failures.append(str(err))
    for row in sessions+sessions[:10]:
        item={"session_id":row["session_id"],"device_id":row["device_id"],
              "event_count":int(row["event_count"]),"total_energy_wh":float(row["total_energy_wh"])}
        producer.produce(name,partition=0,key=json.dumps(row["device_id"]).encode(),
                         value=json.dumps(item).encode(),on_delivery=ack)
        producer.poll(0)
    if producer.flush(30) or failures:
        raise RuntimeError(f"Faust replay not acknowledged: {failures}")
    print(f"Published {len(sessions)+10} records (10 duplicate session IDs) to {name}",flush=True)
    state=Path("/tmp/faust-state-"+tag+".json")
    env=dict(os.environ,FAUST_PROJECTION_ID=tag,FAUST_STATE_OUTPUT=str(state),
             FAUST_EXPECTED_SESSIONS=str(len(sessions)),FAUST_EXPECTED_DELIVERIES=str(len(sessions)+10))
    with (directory/"faust_worker_console.txt").open("w",encoding="utf-8") as log:
        proc=subprocess.Popen([sys.executable,"-m","faust","-A","faust_state_shmahailo","worker","-l","info"],
                              env=env,stdout=log,stderr=subprocess.STDOUT)
        try:
            until=time.monotonic()+120
            while not state.exists():
                if proc.poll() is not None:
                    raise RuntimeError(f"Faust worker exited {proc.returncode}; see results/faust_worker_console.txt")
                if time.monotonic()>until:
                    raise TimeoutError("Faust Table not complete; see results/faust_worker_console.txt")
                time.sleep(1)
            raw=json.loads(state.read_text())
            # Allow changelog/offset flush before graceful stop.
            time.sleep(3)
        finally:
            proc.terminate()
            try: proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill();proc.wait()
    rows=raw["rows"]
    assert raw["received"]==len(sessions)+10 and len(rows)==len(expected)
    assert {r["device_id"] for r in rows}==set(expected)
    assert sum(r["sessions"] for r in rows)==len(sessions)
    for r in rows:
        other=expected[r["device_id"]]
        assert int(other["sessions"])==r["sessions"]
        assert int(other["event_count"])==r["event_count"]
        assert math.isclose(float(other["total_energy_wh"]),r["total_energy_wh"],rel_tol=1e-10)
    with (directory/"faust_panel_state.csv").open("w",newline="",encoding="utf-8") as file:
        writer=csv.DictWriter(file,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    summary={"run_id":run,"input_topic":name,"app_id":"faust-shmahailo-"+tag,
             "panels":len(rows),"sessions":sum(r["sessions"] for r in rows),
             "event_count":sum(r["event_count"] for r in rows),
             "total_energy_wh":math.fsum(r["total_energy_wh"] for r in rows),
             "received":raw["received"],"duplicate_session_records_deduplicated":10,
             "store":"Faust Table memory:// with Kafka changelog","result":"PASS"}
    (directory/"faust_state_verification.json").write_text(json.dumps(summary,indent=2),encoding="utf-8")
    print(json.dumps(summary,indent=2))
    print("SUCCESS: verified Faust state against all 500 Cassandra daily totals.")


if __name__=="__main__":
    main()
