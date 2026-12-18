import unittest
from solar_data import registry, generate, expected_results, check_summary


class SolarTests(unittest.TestCase):
    def setUp(self):
        self.events = list(generate("test", 1760000000000))
        self.expected = expected_results(self.events)

    def test_population(self):
        self.assertEqual(len(registry()), 500)
        self.assertEqual(len(self.events), 6000)
        self.assertEqual(len({e["event_id"] for e in self.events}), 6000)

    def test_determinism(self):
        self.assertEqual(self.events, list(generate("test", 1760000000000)))

    def test_sessions(self):
        sessions = self.expected["sessions"]
        self.assertEqual(len(sessions), 1000)
        self.assertEqual(sum(s["event_count"] for s in sessions), 6000)
        self.assertTrue(all(s["duration_seconds"] == 150 for s in sessions))

    def test_energy(self):
        self.assertAlmostEqual(sum(s["total_energy_wh"] for s in self.expected["sessions"]),
                               sum(e["power_w"] for e in self.events) / 120)

    def test_anomalies(self):
        self.assertEqual(len(self.expected["anomaly_keys"]), 27)
        self.assertEqual(len(set(self.expected["anomaly_keys"])), 27)

    def test_verifier_rejects_bad_record(self):
        item = self.expected["sessions"][0]
        check_summary(item, item)
        with self.assertRaises(AssertionError):
            check_summary(item, dict(item, event_count=99))


if __name__ == "__main__":
    unittest.main()
