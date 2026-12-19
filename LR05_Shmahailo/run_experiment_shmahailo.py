"""Drive real services and save only observed Prometheus API samples.

Run from the host with Python. No extra dependencies. The scenario is reverted
to stochastic normal operation even if the script fails.
"""
import argparse
import csv
import json
import math
import time
from datetime import datetime, timezone
from pathlib import Path
from check_stack_shmahailo import PROM, get, query, ready

CONTROL = Path("control/scenario.json")
RESULTS = Path("results")
VARIANT = {"SolarStationOffline","SolarAbnormalGeneration","SolarMassOutage","SolarZeroProduction"}
QUERIES = {
    "station_status":"solar_station_status",
    "power_mw":"energy_power_mw",
    "expected_mw":"solar_expected_power_mw",
    "irradiance":"solar_irradiance_w_m2",
    "temperature":"solar_temperature_c",
    "efficiency":"solar_efficiency_percent",
    "voltage":"energy_voltage_kv",
    "frequency":"energy_frequency_hz",
    "last_seen_age":"time() - solar_station_last_seen_timestamp_seconds",
    "hourly_mean":"solar_hourly_mean_mw",
    "hourly_deviation":"solar_hourly_deviation_percent",
    "expected_deviation":"solar_expected_deviation_percent",
    "drop_1m":"solar_power_drop_1m_percent",
    "drop_5m":"solar_power_drop_5m_percent",
    "sent":"sum by(kind,status)(energy_messages_sent_total)",
    "received":"sum by(kind)(solar_consumer_records_total)",
    "writes":"sum by(kind,status)(solar_cassandra_writes_total)",
    "write_p95":"histogram_quantile(0.95,sum by(le)(rate(solar_cassandra_write_seconds_bucket[1m])))",
    "lag":"solar_kafka_consumer_lag",
    "events":"sum by(event_type)(solar_events_total)",
    "persisted_events":"solar_persisted_events_total",
    "producer":"solar_kafka_broker_up",
    "cassandra":"solar_cassandra_up",
    "scrape":"up",
    "scenario":"solar_scenario_active",
    "sample_count":"count_over_time(energy_power_mw[1h])",
    "simulation_hour":"solar_simulation_hour",
}


def set_scenario(mode):
    tmp = CONTROL.with_suffix(".tmp")
    tmp.write_text(json.dumps({"scenario":mode}), encoding="ascii")
    tmp.replace(CONTROL)


def active_alerts():
    return get(PROM + "/api/v1/alerts")["data"]["alerts"]


def snapshot(phase):
    return {"utc":datetime.now(timezone.utc).isoformat(),"phase":phase,
            "queries":{name:query(expr) for name,expr in QUERIES.items()},
            "alerts":active_alerts()}


def vals(snapshot, name, key="station"):
    return {r["metric"].get(key,""):float(r["value"][1]) for r in snapshot["queries"][name]
            if math.isfinite(float(r["value"][1]))}


def fired(snapshot):
    return {a["labels"]["alertname"] for a in snapshot["alerts"] if a["state"] == "firing"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline",type=int,default=150,
                        help="Set 3700 for complete real-hour baseline before fault; default is short demo.")
    parser.add_argument("--fault",type=int,default=220)
    parser.add_argument("--recovery",type=int,default=90)
    args = parser.parse_args()
    if args.baseline < 140 or args.fault < 100 or args.recovery < 40:
        parser.error("minimum baseline=140s, fault=100s, recovery=40s")
    RESULTS.mkdir(exist_ok=True)
    health = ready()
    (RESULTS/"stack_health.json").write_text(json.dumps(health,indent=2),encoding="utf-8")
    (RESULTS/"promql_queries.json").write_text(json.dumps(QUERIES,indent=2),encoding="utf-8")
    snapshots = []
    timeline = RESULTS/"experiment_snapshots.jsonl"
    try:
        with timeline.open("w",encoding="utf-8") as file:
            for phase,duration in (("baseline",args.baseline),("fault",args.fault),("recovery",args.recovery)):
                set_scenario(phase)
                t0 = time.monotonic()
                print(f"PHASE {phase}: {duration}s",flush=True)
                while True:
                    t = time.monotonic()
                    snap = snapshot(phase)
                    snapshots.append(snap)
                    file.write(json.dumps(snap,ensure_ascii=False)+"\n")
                    file.flush()
                    status = vals(snap,"station_status")
                    print(f"{phase:8s} +{t-t0:6.0f}s | offline={sum(v==0 for v in status.values())} "
                          f"online={sum(v==1 for v in status.values())} | firing={','.join(sorted(fired(snap))) or '-'}",
                          flush=True)
                    if time.monotonic()-t0 >= duration:
                        break
                    time.sleep(max(0,min(10-(time.monotonic()-t),duration-(time.monotonic()-t0))))
    finally:
        set_scenario("normal")
    fault = [s for s in snapshots if s["phase"]=="fault"]
    baseline = [s for s in snapshots if s["phase"]=="baseline"]
    recovery = [s for s in snapshots if s["phase"]=="recovery"]
    fault_firing=set().union(*(fired(s) for s in fault))
    alert_stations={}
    for sample in fault:
        for alert in sample["alerts"]:
            if alert["state"]=="firing":
                alert_stations.setdefault(alert["labels"]["alertname"],set()).add(alert["labels"].get("station",""))
    expected_station_alerts={
        "SolarStationOffline":{f"SOLAR_KV_{i:03d}" for i in range(1,8)},
        "SolarZeroProduction":{"SOLAR_KV_008"},
        "SolarAbnormalGeneration":{"SOLAR_KV_009"},
    }
    missing_stations={name:sorted(expected-alert_stations.get(name,set()))
                      for name,expected in expected_station_alerts.items()
                      if expected-alert_stations.get(name,set())}
    recovery_status=vals(recovery[-1],"station_status")
    # Compare against a healthy baseline, not expected outcomes treated as measured results.
    reference=baseline[-1]
    observed=fault[-1]
    with (RESULTS/"station_comparison.csv").open("w",newline="",encoding="utf-8") as f:
        fields=["station","baseline_power_mw","fault_power_mw","expected_mw","expected_deviation_pct",
                "hourly_deviation_pct","peak_drop_1m_pct","peak_drop_5m_pct","status","last_seen_age_s",
                "recovery_status","irradiance_w_m2","temperature_c"]
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader()
        metrics={q:vals(observed,q) for q in ["power_mw","expected_mw","expected_deviation","hourly_deviation",
                  "drop_1m","drop_5m","station_status","last_seen_age","irradiance","temperature"]}
        power0=vals(reference,"power_mw")
        peak={q:{} for q in ["drop_1m","drop_5m"]}
        for sample in fault:
            for q in peak:
                for station,value in vals(sample,q).items():
                    peak[q][station]=max(peak[q].get(station,0),value)
        for station in sorted(power0):
            w.writerow(dict(zip(fields,[station,power0[station],metrics["power_mw"].get(station),
                metrics["expected_mw"].get(station),metrics["expected_deviation"].get(station),
                metrics["hourly_deviation"].get(station),peak["drop_1m"].get(station),
                peak["drop_5m"].get(station),metrics["station_status"].get(station),
                metrics["last_seen_age"].get(station),recovery_status.get(station),
                metrics["irradiance"].get(station),metrics["temperature"].get(station)])))
    with (RESULTS/"alert_timeline.csv").open("w",newline="",encoding="utf-8") as f:
        w=csv.writer(f);w.writerow(["utc","phase","alert","state","station","value","active_at"])
        for s in snapshots:
            for a in s["alerts"]:
                w.writerow([s["utc"],s["phase"],a["labels"]["alertname"],a["state"],a["labels"].get("station",""),a.get("value"),a.get("activeAt")])
    final_fault_status=vals(observed,"station_status")
    last_seen_age=vals(observed,"last_seen_age")
    summary={"samples":len(snapshots),"baseline_seconds":args.baseline,"fault_seconds":args.fault,
             "recovery_seconds":args.recovery,"baseline_sample_count_min":min(vals(reference,"sample_count").values()),
             "baseline_full_hour_requested":args.baseline>=3600,
             "variant_alerts_fired":sorted(fault_firing & VARIANT),"variant_alerts_missing":sorted(VARIANT-fault_firing),
             "expected_firing_stations_missing":missing_stations,
             "fault_offline":sum(v==0 for v in final_fault_status.values()),
             "fault_maintenance":sum(v==2 for v in final_fault_status.values()),
             "fault_missing_over_60s":sorted(s for s,a in last_seen_age.items() if a>60),
             "fault_hourly_deviation_gt20_percent":sorted(s for s,d in vals(observed,"hourly_deviation").items() if abs(d)>20),
             "fault_expected_deviation_gt20_percent":sorted(s for s,d in vals(observed,"expected_deviation").items() if abs(d)>20),
             "peak_drop_gt20_percent_1m":sorted(s for s,d in peak["drop_1m"].items() if d>20),
             "peak_drop_gt20_percent_5m":sorted(s for s,d in peak["drop_5m"].items() if d>20),
             "recovery_online":sum(v==1 for v in recovery_status.values()),
             "recovery_variant_alerts":sorted(fired(recovery[-1]) & VARIANT),
             "baseline_generation_mw":sum(vals(reference,"power_mw").values()),
             "fault_generation_mw":sum(vals(observed,"power_mw").values()),
             "recovery_generation_mw":sum(vals(recovery[-1],"power_mw").values())}
    summary["result"]="PASS" if (not summary["variant_alerts_missing"] and not missing_stations and
                                  not (set(summary["recovery_variant_alerts"]) & {"SolarStationOffline","SolarMassOutage","SolarZeroProduction"}) and
                                  summary["fault_offline"]>=7 and summary["fault_maintenance"]==1 and
                                  summary["recovery_online"]==50) else "CHECK"
    (RESULTS/"experiment_summary.json").write_text(json.dumps(summary,indent=2),encoding="utf-8")
    (RESULTS/"prometheus_rules.json").write_text(json.dumps(get(PROM+"/api/v1/rules"),indent=2),encoding="utf-8")
    print(json.dumps(summary,indent=2),flush=True)
    print("Saved real Prometheus samples to results/. Review recovery alerts separately: hourly mean can retain fault history.")
    if summary["result"]!="PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
