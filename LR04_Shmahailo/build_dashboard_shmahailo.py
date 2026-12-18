"""Generate self-contained Ukrainian HTML dashboard from verified local results."""
from pathlib import Path
import argparse
import csv
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timezone


def load_data(results):
    def js(name):
        return json.loads((results / name).read_text(encoding="utf-8-sig"))
    def rows(name):
        with (results/name).open(encoding="utf-8-sig", newline="") as file:
            return list(csv.DictReader(file))
    sink, replay = js("cassandra_sink.json"), js("cassandra_replay.json")
    stream = js("stream_verification.json")
    fault = js("fault_probes.json")
    delivery = js("delivery_benchmark.json")
    daily, sessions, alerts = rows("cassandra_daily_totals.csv"), rows("cassandra_sessions.csv"), rows("cassandra_anomalies.csv")
    run=sink["run_id"]
    assert stream["run_id"] == replay["run_id"] == run
    assert len(daily)==sink["daily_totals"] and len(sessions)==sink["sessions"] and len(alerts)==sink["anomalies"]
    assert all(r["run_id"]==run for r in daily+sessions+alerts)
    assert sum(int(r["event_count"]) for r in sessions)==sink["event_count"]
    assert math.isclose(sum(float(r["total_energy_wh"]) for r in daily),sink["total_energy_wh"],rel_tol=1e-10)
    assert len(delivery["runs"])==6 and fault["passed"]==4
    panels=[]
    for r in daily:
        panels.append({"device":r["device_id"], "date":r["event_day"],
                       "sessions":int(r["sessions"]),"events":int(r["event_count"]),"wh":float(r["total_energy_wh"])})
    by_window=defaultdict(list)
    for s in sessions:
        by_window[int(s["start_ms"])].append(float(s["total_energy_wh"]))
    windows=[{"time":datetime.fromtimestamp(ts/1000,timezone.utc).strftime("%H:%M UTC"),
              "wh":sum(values),"count":len(values)} for ts,values in sorted(by_window.items())]
    rules=Counter(r["rule"] for r in alerts)
    faults=fault["tests"]
    reports=[]
    for a in alerts:
        reports.append({"device":a["device_id"],"rule":a["rule"],"event":a["event_id"],
                        "time":datetime.fromtimestamp(int(a["event_ms"])/1000,timezone.utc).strftime("%H:%M:%S"),
                        "power":float(a["power_w"]),"temp":float(a["temperature_c"]),
                        "irr":float(a["irradiance_w_m2"]),"eff":float(a["efficiency_pct"])})
    faust=js("faust_state_verification.json") if (results/"faust_state_verification.json").exists() else None
    if faust is not None:
        assert faust["run_id"]==run and faust["panels"]==len(panels)
    return dict(sink=sink,replay=replay,stream=stream,delivery=delivery["runs"],faults=faults,
                panels=panels,windows=windows,rules=dict(rules),alerts=reports,faust=faust)


def render_dashboard(template, data):
    """Render all data into HTML; JavaScript is needed only for optional filters."""
    from html import escape
    import re

    def e(value):
        return escape(str(value), quote=True)

    def fmt(x, n=0):
        return f"{x:,.{n}f}".replace(",", " ").replace(".", ",")

    def replace_body(id_, html):
        nonlocal template
        pattern = rf'(<(?:section|div|span|p|footer)\b[^>]*\bid="{id_}"[^>]*>)()'
        template, hits = re.subn(pattern, lambda m: m[1]+html, template, count=1)
        if hits != 1:
            raise ValueError(f"Missing template element {id_}")

    def metric(label, value, detail):
        return f'<div class="metric"><small>{e(label)}</small><strong>{e(value)}</strong><span>{e(detail)}</span></div>'

    def bars(id_, values, color="", digits=0, unit="", max_value=None):
        max_value = max_value if max_value is not None else max((v for _, v in values), default=0)
        rendered = []
        for label, amount in values:
            width = min(100, amount / max_value * 100) if max_value else 0
            rendered.append(
                f'<div class="barrow"><span>{e(label)}</span>'
                f'<div class="barbg" role="img" aria-label="{e(label)} {e(fmt(amount,digits))}">'
                f'<div class="bar {e(color)}" style="width:{width:.3f}%"></div></div>'
                f'<span class="value">{e(fmt(amount,digits)+unit)}</span></div>')
        replace_body(id_, "".join(rendered))

    def td(value, cls=""):
        return f'<td class="{e(cls)}">{e(value)}</td>'

    def table(id_, values, attrs=None):
        nonlocal template
        out=[]
        for i,row in enumerate(values):
            cells="".join(td(*item) if isinstance(item, tuple) else td(item) for item in row)
            out.append(f'<tr{attrs[i] if attrs else ""}>{cells}</tr>')
        pattern = rf'(<table id="{id_}">.*?<tbody>)</tbody>'
        template, hits = re.subn(pattern, lambda m: m[1]+"".join(out)+"</tbody>", template, count=1, flags=re.S)
        if hits != 1:
            raise ValueError(f"Missing table {id_}")

    s,r,st = data["sink"],data["replay"],data["stream"]
    labels={"OVERHEAT":"Перегрів","LOW_EFFICIENCY":"Низький ККД","POWER_OVERRATING":"Перевищення потужності"}
    cases={"participant_no":"Відмова учасника","after_prepare":"Після PREPARE","after_decision":"Після рішення","after_batch":"Після запису"}
    replace_body("day",e(data["panels"][0]["date"]+" · UTC"))
    replace_body("metrics","".join([
        metric("Сонячні панелі",fmt(s["daily_totals"]),"П'ять регіонів Київщини"),
        metric("Вироблена енергія",fmt(s["total_energy_wh"]/1000,3)+" кВт·год","Сумарно за всі сесії"),
        metric("Завершені сесії",fmt(s["sessions"]),fmt(s["event_count"])+" показань"),
        metric("Аномалії",fmt(s["anomalies"]),fmt(st["invalid"])+" некоректний запис"),
    ]))
    bars("windows",[(x["time"],x["wh"]/1000) for x in data["windows"]],digits=3)
    bars("top",[(p["device"],p["wh"]) for p in sorted(data["panels"],key=lambda p:-p["wh"])[:10]],"blue",2," Вт·год")
    bars("rules",[(labels.get(rule,rule),n) for rule,n in sorted(data["rules"].items())],"orange")
    replace_body("validation",e(f'{fmt(st["sessions"])} сесій перевірено, {fmt(st["duplicates"])} дублікатів; {fmt(s["committed_transactions"])} транзакцій COMMITTED.'))
    bars("phases",[(name,s["committed_transactions"]) for name in ("PREPARE_STARTED","PREPARED","COMMIT_DECIDED","COMMITTED")])
    faust=data["faust"]
    replace_body("faust",e(f'Faust Table: {fmt(faust["panels"])} панелей, {fmt(faust["sessions"])} сесій, стан перевірено.' if faust else "Основний state store: Kafka Streams RocksDB із changelog. Окремий тест Faust Table ще не підтверджено."))
    fault=[d for d in data["delivery"] if d["scenario"]=="fault"]
    upper=max([1]+[d[k] for d in fault for k in ("lost","duplicates")])
    bars("lost",[(d["mode"],d["lost"]) for d in fault],"red",max_value=upper)
    bars("dup",[(d["mode"],d["duplicates"]) for d in fault],"orange",max_value=upper)
    def num(x,n=0,cls="num"):
        return fmt(x,n),cls
    table("delivery",[[d["mode"],"Без збою" if d["scenario"]=="clean" else "Збій",num(d["sent"]),num(d["committed_output"]),num(d["unique_output"]),num(d["lost"],cls="num bad" if d["lost"] else "num"),num(d["duplicates"],cls="num warn" if d["duplicates"] else "num"),num(d["read_uncommitted_output"]),num(d["worker_processing_per_s"]),num(d["wall_elapsed_s"],2)] for d in data["delivery"]])
    table("fault",[[cases.get(f["case"],f["case"]),f["before"],f["after"],f'{f["sessions_before"]}/{f["daily_before"]} → {f["sessions_after"]}/{f["daily_after"]}',(f["result"],"ok")] for f in data["faults"]])
    table("replay",[[label,num(s[key],dec),num(r[key],dec)] for label,key,dec in [
        ("Нові транзакції","new_transactions",0),("Повторно використані","reused_transactions",0),
        ("Сесії","sessions",0),("Енергія, Вт·год","total_energy_wh",3),
        ("Час, с","sink_elapsed_s",3),("Сесій/с","session_throughput_per_s",2)]])
    table("panel-table",[[p["device"],p["date"],num(p["sessions"]),num(p["events"]),num(p["wh"],3)] for p in data["panels"]])
    table("alert-table",[[a["device"],a["time"],labels.get(a["rule"],a["rule"]),num(a["power"]),num(a["temp"],2),num(a["irr"],2),num(a["eff"],2)] for a in data["alerts"]],
          [f' data-rule="{e(a["rule"])}"' for a in data["alerts"]])
    replace_body("panel-count",f'{len(data["panels"])} із {len(data["panels"])}')
    replace_body("alert-count",f'{len(data["alerts"])} записів')
    template=template.replace("<!--RULE_OPTIONS-->","".join(f'<option value="{e(rule)}">{e(labels.get(rule,rule))}</option>' for rule in sorted(data["rules"])))
    replace_body("foot",e(f'Джерела: фактичні CSV/JSON каталогу results. Run ID: {s["run_id"]}. Синтетична телеметрія, прискорене відтворення за event time. Звітний dashboard — не live-метрика.'))
    return template


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--results",default="results")
    parser.add_argument("--output",default="results/dashboard_shmahailo.html")
    args=parser.parse_args()
    data=load_data(Path(args.results))
    template=Path(__file__).with_name("dashboard_template.html").read_text(encoding="utf-8")
    out=Path(args.output)
    out.parent.mkdir(parents=True,exist_ok=True)
    out.write_text(render_dashboard(template,data),encoding="utf-8")
    print(f"Dashboard saved: {out} | run={data['sink']['run_id']}")
    print(f"Verified panels={len(data['panels'])}, sessions={data['sink']['sessions']}, anomalies={len(data['alerts'])}, benchmark cases={len(data['delivery'])}")


if __name__=="__main__":
    main()
