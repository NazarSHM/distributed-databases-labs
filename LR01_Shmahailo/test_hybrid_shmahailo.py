import unittest

from hybrid_shmahailo import plan_frame, percentile
from solar_data import generate_records


class HybridTests(unittest.TestCase):
    def test_priority_frame(self):
        records = [{"cloud_factor": i / 10} for i in range(10)]
        planned = plan_frame(records, 20)
        self.assertEqual([x[0] for x in planned], [0, 0, 0, 1, 1, 1, 1, 1, 1, 1])
        self.assertEqual({x[1] for x in planned[:3]}, {27, 28, 29})
        self.assertEqual({x[1] for x in planned}, set(range(20, 30)))

    def test_exact_ratio(self):
        data = list(generate_records(10000))
        counts = {0: 0, 1: 0}
        ids = set()
        for index in range(0, len(data), 10):
            for priority, identity, _ in plan_frame(data[index:index + 10], index):
                counts[priority] += 1
                ids.add(identity)
        self.assertEqual(counts, {0: 3000, 1: 7000})
        self.assertEqual(len(ids), 10000)

    def test_invalid_frame(self):
        with self.assertRaises(ValueError):
            plan_frame([], 0)

    def test_percentile(self):
        self.assertEqual(percentile([1, 2, 3], 50), 2)
        self.assertAlmostEqual(percentile([10, 20], 95), 19.5)


if __name__ == "__main__":
    unittest.main()
