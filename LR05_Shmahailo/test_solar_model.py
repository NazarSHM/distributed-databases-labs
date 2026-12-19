import random
import unittest
from solar_model import (make_sites,frame,event_types,STATIONS,OFFLINE,ONLINE,MAINTENANCE,
                         FORCED_OFFLINE,ZERO,DROP,HOT,REPAIR,VOLTAGE,sunlight)

class ModelTests(unittest.TestCase):
    def setUp(self):
        self.sites=make_sites()
    def frame(self,scenario="baseline",hour=12,seed=1):
        return frame(self.sites,random.Random(seed),hour,scenario,1000)
    def test_sites(self):
        self.assertEqual(len(self.sites),50)
        self.assertEqual(len({s.station for s in self.sites}),50)
        self.assertTrue(all(1<=s.capacity_mw<=25 for s in self.sites))
    def test_night_and_day(self):
        for hour in (0,5,6,20,23):
            self.assertEqual(sunlight(hour),0)
            self.assertTrue(all(r["power_mw"]==0 for r in self.frame(hour=hour)))
        self.assertTrue(all(r["power_mw"]>0 for r in self.frame()))
    def test_ranges(self):
        for r in self.frame():
            self.assertTrue(0<=r["power_mw"]<=r["capacity_mw"])
            self.assertTrue(0<=r["irradiance_w_m2"]<=1000)
            self.assertTrue(0<=r["efficiency_pct"]<=100)
            self.assertTrue(218<=r["voltage_kv"]<=222)
            self.assertTrue(0<=r["cloud_fraction"]<=0.2)
    def test_random_probability(self):
        rng=random.Random(44)
        n=sum(r["status"]==OFFLINE for i in range(400)
              for r in frame(self.sites,rng,12,"normal",i))
        self.assertTrue(.045 <= n/20000 <= .055, n)
    def test_faults(self):
        rows={r["station"]:r for r in self.frame("fault")}
        self.assertEqual({s for s,r in rows.items() if r["status"]==OFFLINE},FORCED_OFFLINE)
        self.assertEqual(rows[ZERO]["power_mw"],0)
        self.assertGreater(rows[ZERO]["irradiance_w_m2"],500)
        self.assertLess(rows[DROP]["power_mw"],.3*rows[DROP]["expected_mw"])
        self.assertGreater(rows[HOT]["temperature_c"],60)
        self.assertEqual(rows[REPAIR]["status"],MAINTENANCE)
        self.assertGreater(rows[VOLTAGE]["voltage_kv"],225)
    def test_recovery(self):
        self.assertTrue(all(r["status"]==ONLINE and r["power_mw"]>0 for r in self.frame("recovery")))
    def test_events(self):
        baseline={r["station"]:r for r in self.frame()}
        fault={r["station"]:r for r in self.frame("fault")}
        recovery={r["station"]:r for r in self.frame("recovery")}
        self.assertEqual(event_types(baseline[STATIONS[0]],fault[STATIONS[0]]),["disconnect"])
        self.assertEqual(event_types(fault[STATIONS[0]],fault[STATIONS[0]]),[])
        self.assertEqual(event_types(fault[STATIONS[0]],recovery[STATIONS[0]]),["recovery"])
        self.assertIn("overheating",event_types(baseline[HOT],fault[HOT]))
        self.assertIn("maintenance",event_types(baseline[REPAIR],fault[REPAIR]))
    def test_twice(self):
        self.assertEqual(self.frame(),self.frame())
if __name__=="__main__":
    unittest.main()
