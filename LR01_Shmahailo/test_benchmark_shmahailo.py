import json
import tempfile
import unittest
from pathlib import Path

from analyze_shmahailo import parse_log_sizes, summarize_compression, summarize_partition, CODECS
from benchmark_shmahailo import build_cases, percentile


class BenchmarkTests(unittest.TestCase):
    def test_matrix(self):
        cases = build_cases()
        self.assertEqual(len(cases), 32)
        self.assertEqual(sum(c.phase == "batch_linger" for c in cases), 9)
        self.assertEqual(sum(c.phase == "compression" for c in cases), 5)
        self.assertEqual(sum(c.phase == "partition_scaling" for c in cases), 9)
        self.assertEqual(sum(c.phase == "batch_unlimited" for c in cases), 9)

    def test_percentile(self):
        self.assertEqual(percentile([1, 2, 3], 50), 2)
        self.assertAlmostEqual(percentile([10, 20], 95), 19.5)

    def test_log_parsing(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "log.txt"
            doc = {"brokers": [{"broker": 1, "logDirs": [{"error": None, "partitions": [
                {"partition": "solar-comp-none-shmahailo-0", "size": 200, "isFuture": False},
                {"partition": "solar-comp-none-shmahailo-1", "size": 100, "isFuture": False},
            ]}]}]}
            path.write_text("Querying brokers\n" + json.dumps(doc), encoding="utf-8-sig")
            self.assertEqual(parse_log_sizes(path), {"solar-comp-none-shmahailo": 300})

    def test_compression(self):
        before = {f"solar-comp-{c}-shmahailo": 100 for c in CODECS}
        after = {f"solar-comp-{c}-shmahailo": 1100 if c == "none" else 600 for c in CODECS}
        rows = [{"phase": "compression", "compression": c, "records": 5000,
                 "records_per_sec": 1000, "mean_latency_ms": 10, "p95_ms": 20,
                 "producer_cpu_seconds": 1} for c in CODECS]
        self.assertEqual(summarize_compression(before, after, rows)[1]["storage_savings_pct"], 50)

    def test_scaling(self):
        rows = [{"phase": "partition_scaling", "partitions": p,
                 "records_per_sec": p * 1000 + delta, "mean_latency_ms": 10}
                for p in (3, 6, 12) for delta in (-10, 0, 10)]
        self.assertEqual(summarize_partition(rows)[2]["scaling_factor"], 4)


if __name__ == "__main__":
    unittest.main()
