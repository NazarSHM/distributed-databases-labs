import json
import tempfile
import unittest
from collections import Counter
from pathlib import Path

from solar_data import decode_256, encode_256, generate_records, write_dataset


class SolarDataTests(unittest.TestCase):
    def setUp(self):
        self.records = list(generate_records())

    def test_count_and_devices(self):
        self.assertEqual(len(self.records), 1000)
        counts = Counter(record["device_id"] for record in self.records)
        self.assertEqual(len(counts), 50)
        self.assertEqual(set(counts.values()), {20})

    def test_deterministic_generation(self):
        self.assertEqual(self.records, list(generate_records()))

    def test_unique_device_timestamps(self):
        self.assertEqual(len({(r["device_id"], r["timestamp"]) for r in self.records}), 1000)

    def test_ranges(self):
        for r in self.records:
            for field, low, high in [
                ("power_output", 0.5, 25), ("efficiency", 15, 22),
                ("temperature", 25, 65), ("voltage", 350, 450),
                ("current", 10, 60), ("maintenance_hours", 100, 3000),
                ("irradiance", 100, 1200), ("cloud_factor", 0, 1),
            ]:
                self.assertGreaterEqual(r[field], low, field)
                self.assertLessEqual(r[field], high, field)
            self.assertTrue(50 <= r["location"]["lat"] <= 51)
            self.assertTrue(30 <= r["location"]["lon"] <= 31)

    def test_round_trip_exact_size(self):
        for record in self.records:
            payload = encode_256(record)
            self.assertEqual(len(payload), 256)
            self.assertEqual(record, decode_256(payload))

    def test_multiple_seeds(self):
        for seed in range(20):
            for r in generate_records(1000, seed):
                self.assertEqual(len(encode_256(r)), 256)

    def test_files(self):
        with tempfile.TemporaryDirectory() as folder:
            full, wire = write_dataset(100, 21, Path(folder))
            self.assertEqual(len(full.read_bytes().splitlines()), 100)
            lines = wire.read_bytes().splitlines()
            self.assertEqual(len(lines), 100)
            self.assertTrue(all(len(line) == 256 for line in lines))
            self.assertEqual(json.loads(full.read_bytes().splitlines()[0]), decode_256(lines[0]))


if __name__ == "__main__":
    unittest.main()
