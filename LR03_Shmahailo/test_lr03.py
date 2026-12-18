"""Pure unit tests; Cassandra integration is the --smoke run."""
import csv
import contextlib
import io
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

from solar_model import (
    DAYS, DEVICE_COUNT, SAMPLES_PER_DAY, SAMPLES_PER_HOUR, START_DAY,
    aggregate_hour, generate_day, hour_batches, percentile,
)
from benchmark_shmahailo import (
    PAYLOAD, aggregate_summary, benchmark, config, data_batches, expected_rows,
    insert_columns, planned_partitions, power_summary, read_arguments,
    row_values, window,
)


class SolarTests(unittest.TestCase):
    def test_population(self):
        self.assertEqual(DEVICE_COUNT * DAYS * SAMPLES_PER_DAY, 1_080_000)
        rows = generate_day(50, START_DAY)
        self.assertEqual(len(rows), 720)
        self.assertEqual(len({(r.device_id, r.measured_at) for r in rows}), 720)
        self.assertEqual(rows[-1].measured_at - rows[0].measured_at, timedelta(minutes=1438))

    def test_deterministic(self):
        a = generate_day(1, START_DAY)
        self.assertEqual(a, generate_day(1, START_DAY))
        self.assertNotEqual(a, generate_day(2, START_DAY))
        self.assertNotEqual(a, generate_day(1, START_DAY + timedelta(days=1)))

    def test_physical_values(self):
        for day in (START_DAY, START_DAY + timedelta(days=29)):
            for station in (1, 10, 25, 50):
                for r in generate_day(station, day):
                    self.assertTrue(0 <= r.cloud_factor <= 1)
                    self.assertEqual(r.weather_state, "clear" if r.cloud_factor < .3 else "cloudy")
                    self.assertTrue(0 <= r.irradiance_w_m2 <= 1000)
                    self.assertTrue(0 <= r.power_kw <= 5.5)
                    self.assertTrue(13 <= r.efficiency_pct <= 22)
                    self.assertTrue(25 <= r.panel_tilt_deg <= 40)
                    self.assertAlmostEqual(r.voltage_v * r.current_a / 1000, r.power_kw, delta=.001)
                    if r.measured_at.hour < 5 or r.measured_at.hour >= 21:
                        self.assertEqual(r.power_kw, 0)

    def test_single_partition_hour_batches(self):
        rows = generate_day(1, START_DAY)
        groups = list(hour_batches(rows))
        self.assertEqual(len(groups), 24)
        for group in groups:
            self.assertEqual(len(group), SAMPLES_PER_HOUR)
            self.assertEqual(len({r.bucket_hour for r in group}), 1)
            for schema, keys in (("simple", (0,)), ("hourly", (0, 1)), ("daily", (0, 1))):
                values = [row_values(row, schema) for row in group]
                self.assertEqual(len(values[0]), len(insert_columns(schema)))
                self.assertEqual(len({tuple(v[i] for i in keys) for v in values}), 1)

    def test_aggregate(self):
        rows = generate_day(1, START_DAY)
        hourly = [aggregate_hour(h) for h in hour_batches(rows)]
        a = aggregate_summary([r[2:] for r in hourly])
        b = power_summary([(r.measured_at,) + r.payload() for r in rows])
        self.assertEqual(a[0], b[0])
        for x, y in zip(a[1:], b[1:]):
            self.assertAlmostEqual(x, y, places=10)

    def test_percentile(self):
        self.assertEqual(percentile([1, 2, 3], 50), 2)
        self.assertAlmostEqual(percentile([0, 100], 95), 95)
        with self.assertRaises(ValueError):
            percentile([], 95)


class BenchmarkTests(unittest.TestCase):
    def test_partition_plan(self):
        cfg = config(SimpleNamespace(smoke=False))
        plan = {r["schema"]: r for r in planned_partitions(cfg)}
        self.assertEqual(plan["simple"]["rows_per_partition"], 21_600)
        self.assertEqual(plan["hourly"]["logical_partitions"], 36_000)
        self.assertEqual(plan["daily"]["logical_partitions"], 1_500)
        self.assertEqual(plan["aggregate"]["total_rows"], 36_000)
        for schema in ("simple", "hourly", "daily"):
            self.assertEqual(plan[schema]["total_rows"], 1_080_000)

    def test_queries(self):
        for scenario, hours, count in (("latest_hour", 1, 30), ("latest_100", 4, 100),
                                       ("range_6h", 6, 180), ("daily_aggregation", 24, 720)):
            start, end = window(START_DAY, scenario)
            self.assertEqual(len(expected_rows(1, START_DAY, scenario)), count)
            for schema in ("simple", "hourly", "daily"):
                args = read_arguments(schema, "SOLAR_KV_001", start, end)
                self.assertEqual(len(args), hours if schema == "hourly" else 1)
                self.assertEqual(args[0][-2], start)
                self.assertEqual(args[-1][-1], end)

    def test_smoke_batches(self):
        cfg = config(SimpleNamespace(smoke=True))
        for schema in ("simple", "hourly", "daily", "aggregate"):
            batches = list(data_batches(schema, cfg))
            self.assertEqual(sum(len(x[2]) for x in batches), 48 if schema == "aggregate" else 1440)
            for _, _, rows in batches:
                self.assertTrue(all(len(r) == len(insert_columns(schema)) for r in rows))

    def test_benchmark_fake_session(self):
        # A deterministic in-memory stand-in tests client-side query orchestration.
        # It is NOT a Cassandra performance test.
        class FakeSession:
            def prepare(self, query):
                return query

            def execute(self, query, args):
                number = int(args[0].split("_")[-1])
                if "hourly_aggregates" in query:
                    return [aggregate_hour(x)[2:] for x in hour_batches(generate_day(number, args[1]))]
                start, end = args[-2:]
                return [(r.measured_at,) + r.payload() for r in generate_day(number, start.date())
                        if start <= r.measured_at < end]

        with tempfile.TemporaryDirectory() as work:
            with contextlib.redirect_stdout(io.StringIO()):
                benchmark(FakeSession(), config(SimpleNamespace(smoke=True)), Path(work), 2)
            with (Path(work) / "read_summary.csv").open(newline="") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), 13)
            self.assertTrue(all(int(r["iterations"]) == 2 for r in rows))


if __name__ == "__main__":
    unittest.main()
