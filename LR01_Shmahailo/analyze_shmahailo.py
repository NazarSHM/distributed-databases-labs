"""Analyze measured Kafka log size deltas and experiment results."""

import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
CODECS = ("none", "snappy", "lz4", "zstd", "gzip")


def parse_log_sizes(path):
    sizes = defaultdict(int)
    text = path.read_text(encoding="utf-8-sig")
    obj = None
    for line in text.splitlines():
        try:
            candidate = json.loads(line.strip())
        except json.JSONDecodeError:
            continue
        if isinstance(candidate, dict) and "brokers" in candidate:
            obj = candidate
    if obj is None:
        raise ValueError(f"No Kafka log-dir JSON found in {path}")
    for broker in obj["brokers"]:
        for directory in broker["logDirs"]:
            if directory.get("error"):
                raise ValueError(f"Broker log directory error: {directory['error']}")
            for partition in directory.get("partitions", []):
                if not partition.get("isFuture", False):
                    topic = partition["partition"].rsplit("-", 1)[0]
                    sizes[topic] += int(partition["size"])
    return dict(sizes)


def summarize_compression(before, after, rows):
    deltas = {}
    for codec in CODECS:
        topic = f"solar-comp-{codec}-shmahailo"
        if topic not in before or topic not in after:
            raise ValueError(f"Missing log size for {topic}")
        deltas[codec] = after[topic] - before[topic]
        if deltas[codec] <= 0:
            raise ValueError(f"Log size delta must be positive for {codec}")
    baseline = deltas["none"]
    result = []
    for codec in CODECS:
        case_rows = [r for r in rows if r["phase"] == "compression" and r["compression"] == codec]
        if len(case_rows) != 1 or int(case_rows[0]["records"]) != 5000:
            raise ValueError(f"Unexpected compression runs for {codec}")
        row = case_rows[0]
        result.append({
            "algorithm": codec,
            "records": row["records"],
            "records_per_sec": row["records_per_sec"],
            "mean_latency_ms": row["mean_latency_ms"],
            "p95_ms": row["p95_ms"],
            "stored_bytes": deltas[codec],
            "storage_savings_pct": round(100 * (1 - deltas[codec] / baseline), 3),
            "producer_cpu_seconds": row["producer_cpu_seconds"],
        })
    return result


def summarize_partition(rows):
    groups = defaultdict(list)
    for row in rows:
        if row["phase"] == "partition_scaling":
            groups[int(row["partitions"])].append(row)
    if set(groups) != {3, 6, 12} or any(len(g) != 3 for g in groups.values()):
        raise ValueError("Expected three repetitions per partition count")
    rates = {p: median(float(r["records_per_sec"]) for r in group)
             for p, group in groups.items()}
    return [
        {
            "partitions": p,
            "median_records_per_sec": round(rates[p], 3),
            "median_mean_latency_ms": round(median(float(r["mean_latency_ms"])
                                                    for r in groups[p]), 3),
            "scaling_factor": round(rates[p] / rates[3], 3),
            "relative_efficiency_pct": round(100 * (rates[p] / rates[3]) / (p / 3), 3),
            "min_rate": min(float(r["records_per_sec"]) for r in groups[p]),
            "max_rate": max(float(r["records_per_sec"]) for r in groups[p]),
        }
        for p in (3, 6, 12)
    ]


def write_csv(name, rows):
    with (RESULTS / name).open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def main():
    with (RESULTS / "benchmark_results.csv").open(newline="", encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    if len(rows) != 32:
        raise ValueError(f"Expected 32 completed cases, got {len(rows)}")

    before = parse_log_sizes(RESULTS / "logdirs_before.txt")
    after = parse_log_sizes(RESULTS / "logdirs_after.txt")
    compression = summarize_compression(before, after, rows)
    partitions = summarize_partition(rows)

    batch = [row for row in rows if row["phase"] == "batch_linger"]
    uncapped = defaultdict(list)
    for row in rows:
        if row["phase"] == "batch_unlimited":
            uncapped[(int(row["batch_size"]), int(row["linger_ms"]))].append(row)
    unlimited = [
        {"batch_size": key[0], "linger_ms": key[1],
         "median_records_per_sec": round(median(float(r["records_per_sec"]) for r in group), 3),
         "median_mean_latency_ms": round(median(float(r["mean_latency_ms"]) for r in group), 3)}
        for key, group in sorted(uncapped.items())
    ]

    write_csv("batch_linger_summary.csv", batch)
    write_csv("compression_summary.csv", compression)
    write_csv("partition_summary.csv", partitions)
    write_csv("batch_unlimited_summary.csv", unlimited)

    print("BATCH/LINGER (target 1000 records/s)")
    for r in batch:
        print(f"{int(r['batch_size']) // 1024:3} KiB / {int(r['linger_ms']):2} ms | "
              f"{float(r['records_per_sec']):9.2f} records/s | "
              f"mean {float(r['mean_latency_ms']):7.3f} ms | p95 {float(r['p95_ms']):7.3f} ms")
    print("\nCOMPRESSION (relative Kafka log size, same 5000 records)")
    for r in compression:
        print(f"{r['algorithm']:6} | {r['stored_bytes']:9} bytes | "
              f"savings {r['storage_savings_pct']:7.2f}% | "
              f"mean {float(r['mean_latency_ms']):7.3f} ms")
    print("\nPARTITION SCALING (median of 3 runs, unrestricted producer)")
    for r in partitions:
        print(f"{r['partitions']:2} partitions | {r['median_records_per_sec']:10.2f} records/s | "
              f"{r['scaling_factor']:6.3f}x")
    print("\nUNRESTRICTED BATCH THROUGHPUT (median of 3 runs)")
    for r in unlimited:
        print(f"{r['batch_size'] // 1024:3} KiB / {r['linger_ms']:2} ms | "
              f"{r['median_records_per_sec']:10.2f} records/s | "
              f"mean {r['median_mean_latency_ms']:7.3f} ms")
    print("\nSaved all CSV summaries in results/.")


if __name__ == "__main__":
    main()
