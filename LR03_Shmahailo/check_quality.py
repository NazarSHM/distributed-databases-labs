"""Parse real nodetool logs and emit threshold alerts for the report."""
from __future__ import annotations

import re
from pathlib import Path
from benchmark_shmahailo import ROOT, atomic_csv, read_csv

OUT = ROOT / "results"
FIELDS = {
    "Space used (live)": "live_bytes",
    "Space used (total)": "total_bytes",
    "SSTable Compression Ratio": "compression_ratio",
    "Number of partitions (estimate)": "partition_estimate",
    "Compacted partition mean bytes": "partition_mean_bytes",
    "Compacted partition maximum bytes": "partition_max_bytes",
}


def decode(path):
    data = path.read_bytes()
    return data.decode("utf-16" if data.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig",
                       errors="replace")


def parse_stats(text, stage, node):
    rows = []
    current = None
    for line in text.splitlines():
        m = re.match(r"^\s*Table(?: \(index\))?:\s*(\S+)\s*$", line)
        if m:
            current = {"stage": stage, "node": node, "table": m[1],
                       **{name: "" for name in FIELDS.values()}}
            rows.append(current)
            continue
        if current is None or ":" not in line:
            continue
        k, value = line.strip().split(":", 1)
        if k not in FIELDS:
            continue
        v = value.strip().replace(",", "")
        try:
            current[FIELDS[k]] = float(v) if k == "SSTable Compression Ratio" else int(v)
        except ValueError:
            pass  # do not invent missing or human-readable values
    return rows


def main():
    disk = []
    for path in sorted(OUT.glob("tablestats_*_cassandra*.txt")):
        m = re.fullmatch(r"tablestats_(baseline|optimized)_(cassandra[123])\.txt", path.name)
        if m:
            disk.extend(parse_stats(decode(path), *m.groups()))
    if disk:
        atomic_csv(OUT / "disk_summary.csv", disk)
    alerts = []
    def add(check, location, value, threshold, status):
        alerts.append(dict(check=check, location=location, observed=value,
                           threshold=threshold, status=status))
    for file in ("read_summary.csv", "filter_summary.csv", "fanout_summary.csv"):
        for r in read_csv(OUT / file):
            value = float(r["p95_ms"])
            add("read_p95_ms", f"{file}/{r.get('schema',r.get('method'))}/{r['query']}",
                value, "<20", "PASS" if value < 20 else "ALERT")
    for r in disk:
        location = f"{r['stage']}/{r['node']}/{r['table']}"
        if r["partition_max_bytes"] != "":
            v = r["partition_max_bytes"]
            if v > 0:
                add("max_compacted_partition_bytes", location, v, "<100000000",
                    "PASS" if v < 100_000_000 else "ALERT")
        ratio = r["compression_ratio"]
        if ratio != "" and 0 < ratio <= 1:
            savings = round((1 - ratio) * 100, 4)
            add("compression_savings_pct", location, savings, ">40",
                "PASS" if savings > 40 else "ALERT")
    if not disk:
        print("WARNING: no parsed nodetool tablestats; no physical disk claims.")
    if not alerts:
        raise RuntimeError("no measurements to check")
    atomic_csv(OUT / "quality_alerts.csv", alerts)
    for r in alerts:
        if r["status"] == "ALERT":
            print(f"ALERT {r['check']} {r['location']}: {r['observed']} target {r['threshold']}")
    print(f"QUALITY: {sum(r['status']=='PASS' for r in alerts)} PASS; "
          f"{sum(r['status']=='ALERT' for r in alerts)} ALERT; actual measured values preserved.")
    print("This is an offline threshold check, not a continuously deployed alerting service.")


if __name__ == "__main__":
    main()
