"""Supplementary Faust Table: per-device state across completed Kafka Streams sessions."""
import faust
import os
import math
import json
from pathlib import Path

PREFIX=os.environ["FAUST_PROJECTION_ID"]
app=faust.App("faust-shmahailo-"+PREFIX,broker=os.environ.get("FAUST_BROKER","kafka://kafka:29092"),
              store="memory://",topic_partitions=1,topic_replication_factor=1,
              table_standby_replicas=0,consumer_auto_offset_reset="earliest",
              broker_commit_interval=1.0,web_enabled=False,
              datadir="/tmp/faust-"+PREFIX,value_serializer="json",key_serializer="json")
source=app.topic("solar-faust-sessions-shmahailo-"+PREFIX,partitions=1,
                 key_type=str,key_serializer="json",value_serializer="json")
panel_state=app.Table("panel_state",default=dict,partitions=1,
                      key_type=str)
OUTPUT=Path(os.environ["FAUST_STATE_OUTPUT"])
EXPECTED=int(os.environ.get("FAUST_EXPECTED_SESSIONS","1000"))
EXPECTED_DELIVERIES=int(os.environ.get("FAUST_EXPECTED_DELIVERIES","1010"))
received=0
emitted=False


@app.agent(source)
async def accumulate(stream):
    global received
    async for device, event in stream.items():
        if device != event["device_id"]:
            raise ValueError("Wrong Faust table key")
        # Assign rather than mutating in place, to emit a changelog record.
        sessions=dict(panel_state[device])
        sid=event["session_id"]
        contribution=[int(event["event_count"]),float(event["total_energy_wh"])]
        if sid in sessions and sessions[sid]!=contribution:
            raise ValueError("Conflicting session in Faust state")
        sessions[sid]=contribution
        panel_state[device]=sessions
        received+=1


@app.timer(interval=2.0)
async def export_completed():
    global emitted
    if emitted or received<EXPECTED_DELIVERIES:
        return
    rows=[]
    for device, sessions in panel_state.items():
        rows.append({"device_id":device,"sessions":len(sessions),
                     "event_count":sum(v[0] for v in sessions.values()),
                     "total_energy_wh":math.fsum(v[1] for v in sessions.values())})
    if sum(r["sessions"] for r in rows)!=EXPECTED:
        return
    value={"received":received,"rows":sorted(rows,key=lambda x:x["device_id"])}
    temporary=OUTPUT.with_suffix(".tmp")
    temporary.write_text(json.dumps(value,indent=2),encoding="utf-8")
    temporary.replace(OUTPUT)
    emitted=True
    print(f"Faust Table complete: {len(rows)} devices, {EXPECTED} unique sessions, {received} received",flush=True)
