"""Generate reproducible native Grafana dashboard JSON (no synthetic stored metrics)."""
import json
from pathlib import Path

DS = {"type":"prometheus","uid":"solar-prometheus"}
panels = []

def add(title, typ, x, y, w, h, queries, unit="short", description="", options=None, defaults=None):
    targets = []
    for i, q in enumerate(queries):
        expr, legend, instant = q
        targets.append({"refId":chr(65+i), "datasource":DS,"expr":expr,"legendFormat":legend,
                        "instant":instant,"range":not instant,"editorMode":"code",
                        **({"format":"table"} if typ=="table" else {})})
    panel={"id":len(panels)+1,"title":title,"type":typ,"datasource":DS,"gridPos":{"x":x,"y":y,"w":w,"h":h},
           "targets":targets,"description":description,
           "fieldConfig":{"defaults":{"unit":unit,"color":{"mode":"palette-classic"},**(defaults or {})},"overrides":[]},
           "options":options or {}}
    panels.append(panel)

def instant(expr, legend=""):
    return expr,legend,True
def series(expr, legend=""):
    return expr,legend,False

states = {"mappings":[{"type":"value","options":{
    "0":{"text":"OFFLINE","color":"red","index":0},
    "1":{"text":"ONLINE","color":"green","index":1},
    "2":{"text":"MAINTENANCE","color":"orange","index":2}}}],
    "color":{"mode":"thresholds"},"thresholds":{"mode":"absolute","steps":[{"color":"red","value":None},{"color":"green","value":1},{"color":"orange","value":2}]}}
stat_options={"colorMode":"value","graphMode":"none","justifyMode":"auto","orientation":"auto",
              "reduceOptions":{"calcs":["lastNotNull"],"fields":"","values":False},"textMode":"auto"}
add("Станції онлайн","stat",0,0,6,4,[instant("count(solar_station_status == 1) or vector(0)")],options=stat_options)
add("Станції офлайн","stat",6,0,6,4,[instant("count(solar_station_status == 0) or vector(0)")],options=stat_options,
    defaults={"color":{"mode":"thresholds"},"thresholds":{"mode":"absolute","steps":[{"color":"green","value":None},{"color":"red","value":6}]}})
add("Сумарна генерація","stat",12,0,6,4,[instant("sum(energy_power_mw)")],"suffix: MW",options=stat_options)
add("Активні алерти","stat",18,0,6,4,[instant('count(ALERTS{alertstate="firing"}) or vector(0)')],options=stat_options)
add("Карта статусів • 50 станцій","stat",0,4,24,12,[instant("solar_station_status","{{station}}")],
    description="0 offline, 1 online, 2 maintenance. Центральний симулятор публікує статус навіть за відсутності телеметрії.",
    options={**stat_options,"colorMode":"background","textMode":"value_and_name"},defaults=states)
add("Генерація: фактична і очікувана","timeseries",0,16,12,8,
    [series("sum(energy_power_mw)","Фактична"),series("sum(solar_expected_power_mw)","Очікувана")],"suffix: MW")
add("Стрічка подій за останню годину","timeseries",12,16,12,8,
    [series("sum by(event_type)(increase(solar_events_total[1m]))","{{event_type}}")],
    description="Динаміка центральних подій за хвилину; історію за годину обирає часовий діапазон dashboard.")
add("Історія статусів станцій","state-timeline",0,24,24,16,[series("solar_station_status","{{station}}")],
    defaults=states,options={"mergeValues":True,"showValue":"never","alignValue":"left","rowHeight":0.65,
                            "legend":{"showLegend":True,"displayMode":"list","placement":"bottom"}})
add("Список станцій із проблемами","table",0,40,12,8,
    [instant("(solar_station_status != 1) or (solar_station_status and on(station) (abs(solar_expected_deviation_percent) > 20))")],
    description="Значення статусу: 0 offline, 1 online з відхиленням >20%, 2 maintenance.",
    options={"showHeader":True})
add("Найбільші абсолютні відхилення від очікуваної генерації (%)","bargauge",12,40,12,8,
    [instant("topk(10,abs(solar_expected_deviation_percent))","{{station}}")],"percent",
    options={"orientation":"horizontal","displayMode":"gradient","reduceOptions":{"calcs":["lastNotNull"],"fields":"","values":False}})
add("Відхилення від середнього за останню годину (%)","timeseries",0,48,12,8,
    [series("solar_hourly_deviation_percent","{{station}}")],"percent",
    description="До накопичення 60 хвилин вікно містить лише наявні зразки.")
add("Раптові падіння за 1 хвилину (%)","bargauge",12,48,12,8,
    [instant("topk(10,solar_power_drop_1m_percent)","{{station}}")],"percent",
    options={"orientation":"horizontal","displayMode":"gradient","reduceOptions":{"calcs":["lastNotNull"],"fields":"","values":False}})
add("Температура: максимум по станціях","timeseries",0,56,8,7,[series("max(solar_temperature_c)","Максимум")],"celsius")
add("Сонячна радіація: середня","timeseries",8,56,8,7,[series("avg(solar_irradiance_w_m2)","Середня")],"suffix: W/m²")
add("ККД: середній","timeseries",16,56,8,7,[series("avg(solar_efficiency_percent)","Середній")],"percent")
add("Напруга: мінімум і максимум","timeseries",0,63,12,7,
    [series("min(energy_voltage_kv)","min"),series("max(energy_voltage_kv)","max")],"suffix: kV")
add("Частота: мінімум і максимум","timeseries",12,63,12,7,
    [series("min(energy_frequency_hz)","min"),series("max(energy_frequency_hz)","max")],"hertz")
add("Kafka: ACK / збережені записи за секунду","timeseries",0,70,12,8,
    [series('sum(rate(energy_messages_sent_total{status="success"}[1m]))',"ACK"),
     series("sum(rate(solar_consumer_records_total[1m]))","Cassandra + offset commit")],"ops")
add("Kafka: consumer lag по партиціях","timeseries",12,70,12,8,
    [series("solar_kafka_consumer_lag and on() (solar_kafka_lag_probe_up == 1)","partition {{partition}}")])
add("Cassandra: записи та помилки за секунду","timeseries",0,78,12,8,
    [series('sum(rate(solar_cassandra_writes_total{status="success"}[1m]))',"Успішні"),
     series('sum(rate(solar_cassandra_writes_total{status="error"}[1m]))',"Помилки")],"ops")
add("Cassandra: p95 часу CQL запису","timeseries",12,78,12,8,
    [series("histogram_quantile(0.95,sum by(le)(rate(solar_cassandra_write_seconds_bucket[1m])))","p95")],"s")
add("Доступність сервісів","stat",0,86,24,5,[instant("up","{{job}}"),instant("solar_kafka_broker_up","Kafka metadata"),
    instant("solar_cassandra_up","Cassandra CQL"),instant("solar_kafka_lag_probe_up","Kafka lag probe")],
    options={**stat_options,"colorMode":"background","textMode":"value_and_name"},
    defaults={"mappings":[{"type":"value","options":{"0":{"text":"DOWN","color":"red"},"1":{"text":"UP","color":"green"}}}]})
dashboard={"uid":"solar-lr05-shmahailo","title":"ЛР №5 | Моніторинг сонячних станцій — Шмагайло",
           "tags":["LR05","Shmahailo","Variant-1V"],"timezone":"browser","schemaVersion":39,
           "version":1,"refresh":"10s","time":{"from":"now-1h","to":"now"},"panels":panels,
           "editable":False,"description":"Variant 1В: Prometheus collects live simulation and Kafka/Cassandra application probes."}
Path("grafana/dashboards/solar.json").write_text(json.dumps(dashboard,ensure_ascii=False,indent=2),encoding="utf-8")
