"""Offline checks for benchmark logic; no Cassandra server required."""
import unittest
from cassandra_shmahailo import assert_equivalent, reading_signature, run_paired_benchmark
from solar_model import generate_samples


class BenchmarkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = generate_samples()[:144]

    def test_equivalent_reordered(self):
        assert_equivalent(self.rows, self.rows[::-1], reading_signature, "same readings")

    def test_detect_missing_and_duplicate(self):
        with self.assertRaises(RuntimeError):
            assert_equivalent(self.rows[:-1], self.rows, reading_signature, "missing")
        with self.assertRaises(RuntimeError):
            assert_equivalent(self.rows[:-1] + self.rows[:1], self.rows,
                              reading_signature, "duplicate")

    def test_paired_benchmark(self):
        trials, summaries = run_paired_benchmark(
            "test", [("a", 1, lambda: self.rows[:]), ("b", 2, lambda: self.rows[::-1])],
            self.rows, 3,
        )
        self.assertEqual(len(trials), 6)
        self.assertEqual([x["trials"] for x in summaries], [3, 3])
        self.assertEqual([x["queries_per_trial"] for x in summaries], [1, 2])
        self.assertTrue(all(x["returned_rows"] == 144 for x in trials))
        self.assertEqual([x["schema"] for x in trials], ["a", "b", "b", "a", "a", "b"])


if __name__ == "__main__":
    unittest.main()
