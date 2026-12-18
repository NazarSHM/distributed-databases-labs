import unittest
from collections import Counter
from datetime import timedelta
from pathlib import Path

from solar_model import (
    DAY, REGIONS, SAMPLES_PER_STATION, STATION_COUNT, generate_samples,
    group_by_region, group_by_station, hourly_profile, percentile,
    station_region, summarize_power,
)


class SolarTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = generate_samples()
        cls.stations = group_by_station(cls.rows)

    def test_population(self):
        self.assertEqual(len(self.rows), 7200)
        self.assertEqual(len(self.stations), STATION_COUNT)
        self.assertEqual(set(Counter(r.region for r in self.rows).values()), {1440})
        self.assertEqual(set(r.region for r in self.rows), set(REGIONS))

    def test_time_and_uniqueness(self):
        self.assertEqual(len({(r.station_id, r.measured_at) for r in self.rows}), 7200)
        for rows in self.stations.values():
            self.assertEqual(len(rows), SAMPLES_PER_STATION)
            self.assertEqual(rows[0].measured_at.date(), DAY)
            self.assertEqual(rows[0].measured_at.hour, 0)
            self.assertEqual(rows[-1].measured_at.hour, 23)
            self.assertEqual(rows[-1].measured_at.minute, 50)
            self.assertTrue(all(b.measured_at - a.measured_at == timedelta(minutes=10)
                                for a, b in zip(rows, rows[1:])))

    def test_reproducibility(self):
        self.assertEqual(self.rows, generate_samples())
        self.assertNotEqual(self.rows, generate_samples(seed=22))

    def test_physical_model(self):
        for r in self.rows:
            self.assertGreaterEqual(r.power_kw, 0)
            self.assertLessEqual(r.power_kw, 25)
            self.assertGreaterEqual(r.cloud_factor, 0)
            self.assertLessEqual(r.cloud_factor, 1)
            self.assertGreater(r.voltage_v, 0)
            self.assertAlmostEqual(r.power_kw * 1000 / r.voltage_v, r.current_a, delta=0.001)
            if r.measured_at.hour < 6 or r.measured_at.hour >= 16:
                self.assertEqual(r.power_kw, 0)

    def test_energy(self):
        rows = self.stations["SOLAR_KV_001"]
        result = summarize_power(rows)
        self.assertEqual(result["samples"], 144)
        self.assertAlmostEqual(result["energy_kwh"], sum(r.power_kw for r in rows) / 6, places=5)
        self.assertEqual(result["peak_power_kw"], max(r.power_kw for r in rows))
        a = sum(summarize_power(rs)["energy_kwh"] for rs in group_by_region(self.rows).values())
        b = summarize_power(self.rows)["energy_kwh"]
        self.assertAlmostEqual(a, b, delta=0.00001)

    def test_hourly(self):
        profile = hourly_profile(self.stations["SOLAR_KV_001"])
        self.assertEqual(len(profile), 24)
        self.assertTrue(all(r["samples"] == 6 for r in profile))
        self.assertEqual(profile[0]["mean_power_kw"], 0)
        self.assertGreater(profile[11]["mean_power_kw"], 0)

    def test_percentile(self):
        self.assertEqual(percentile([1, 2, 3, 4], 50), 2.5)
        self.assertAlmostEqual(percentile([10, 20], 95), 19.5)
        with self.assertRaises(ValueError):
            percentile([], 95)

    def test_station_region_limits(self):
        self.assertEqual(station_region(1), REGIONS[0])
        self.assertEqual(station_region(50), REGIONS[-1])
        with self.assertRaises(ValueError):
            station_region(0)

    def test_schema_five_tables(self):
        text = (Path(__file__).parent / "schema.cql").read_text()
        self.assertEqual(text.count("CREATE TABLE IF NOT EXISTS"), 5)
        self.assertIn("PRIMARY KEY ((region, reading_day), station_id, measured_at)", text)
        self.assertIn("PRIMARY KEY (station_id, measured_at)", text)


if __name__ == "__main__":
    unittest.main()
