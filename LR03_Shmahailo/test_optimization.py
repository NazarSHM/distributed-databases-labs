"""Pure checks; integration requires the user's Cassandra cluster."""
import json
import unittest
from datetime import datetime
from optimize_shmahailo import HIGH, CLEAR, hour_expected
from operations_shmahailo import rows_jsonl
from check_quality import parse_stats
from solar_model import START_DAY, generate_day


class OptimizationTests(unittest.TestCase):
    def test_filters(self):
        rows = generate_day(1, START_DAY)
        for h in range(24):
            for kind, predicate in (("high_irradiance", lambda r: r.irradiance_w_m2 >= HIGH),
                                    ("clear_weather", lambda r: r.cloud_factor < CLEAR)):
                chosen = hour_expected(1, START_DAY, h, kind)
                self.assertEqual(len(chosen), sum(r.measured_at.hour == h and predicate(r)
                                                  for r in rows))
                self.assertTrue(all(x[0].hour == h for x in chosen))
    def test_clear_index_equivalence(self):
        for number in (1, 21, 50):
            for r in generate_day(number, START_DAY):
                self.assertEqual(r.weather_state == "clear", r.cloud_factor < CLEAR)
    def test_logical_backup_roundtrip(self):
        rows = [(r.measured_at,) + r.payload() for r in reversed(generate_day(1, START_DAY))]
        restored = []
        for line in rows_jsonl(rows).decode().splitlines():
            obj = json.loads(line)
            restored.append((datetime.fromisoformat(obj[0]), *obj[1:]))
        self.assertEqual(len(restored), 720)
        self.assertEqual(restored, rows)
        self.assertEqual(rows_jsonl(restored), rows_jsonl(rows))
    def test_nodetool_parser(self):
        sample = ("\tTable: telemetry_daily\n\tSpace used (live): 12000\n"
                  "\tSSTable Compression Ratio: 0.4\n"
                  "\tNumber of partitions (estimate): 1500\n"
                  "\tCompacted partition maximum bytes: 89000\n")
        row = parse_stats(sample, "baseline", "cassandra1")[0]
        self.assertEqual(row["live_bytes"], 12000)
        self.assertEqual(row["compression_ratio"], .4)
        self.assertEqual(row["partition_estimate"], 1500)
        self.assertEqual(row["partition_max_bytes"], 89000)
        self.assertEqual(row["partition_mean_bytes"], "")


if __name__ == "__main__":
    unittest.main()
