
import unittest
from two_phase_shmahailo import Coordinator, votes
from solar_data import generate, expected_results


class MemoryStore:
    def __init__(self):
        self.states, self.events, self.sessions, self.daily = {}, {}, {}, {}
        self.applies = 0

    def begin(self, run, tx, body):
        key = (run, tx)
        created = key not in self.states
        self.states.setdefault(key, {"payload":body,"status":"PREPARING"})
        return self.states[key].copy(), created

    def audit(self, run, tx, phase, detail):
        self.events.setdefault((run, tx, phase),detail)

    def transition(self, run, tx, previous, target, one, two):
        assert self.states[(run,tx)]["status"]==previous
        self.states[(run,tx)].update(status=target,one=one,two=two)

    def apply(self, p):
        self.applies += 1
        self.sessions[p["session_id"]] = p
        self.daily[p["session_id"]] = p["total_energy_wh"]


class Crash(Exception):
    pass


class Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.payload = expected_results(list(generate("test", 1760000000000)))["sessions"][0]

    def setUp(self):
        self.store = MemoryStore()
        self.c = Coordinator(self.store)

    def test_vote(self):
        self.assertEqual(votes(self.payload), (True,True))
        self.assertEqual(votes(self.payload, True), (True,False))

    def test_commit_and_replay(self):
        self.assertEqual(self.c.execute(self.payload),("COMMITTED",True))
        self.assertEqual(self.c.execute(self.payload),("COMMITTED",False))
        self.assertEqual(self.store.applies,1)
        self.assertEqual(len(self.store.events),4)

    def test_abort(self):
        self.assertEqual(self.c.execute(self.payload,reject_daily=True),("ABORTED",True))
        self.assertEqual(self.c.execute(self.payload),("ABORTED",False))
        self.assertFalse(self.store.sessions)
        self.assertFalse(self.store.daily)

    def test_recover_after_prepare(self):
        self.crash_and_recover("after_prepare","PREPARED",0,1)

    def test_recover_after_decision(self):
        self.crash_and_recover("after_decision","COMMIT_DECIDED",0,1)

    def test_recover_after_batch(self):
        self.crash_and_recover("after_batch","COMMIT_DECIDED",1,2)

    def crash_and_recover(self, phase, status, before, after):
        def fail(p):
            if p==phase:
                raise Crash(p)
        with self.assertRaises(Crash):
            self.c.execute(self.payload,crash=fail)
        row = self.store.states[(self.payload["run_id"],self.payload["session_id"])]
        self.assertEqual(row["status"],status)
        self.assertEqual(self.store.applies,before)
        self.assertEqual(Coordinator(self.store).execute(self.payload),("COMMITTED",False))
        self.assertEqual(len(self.store.sessions),1)
        self.assertEqual(len(self.store.daily),1)
        self.assertEqual(self.store.applies,after)
        self.assertEqual(len(self.store.events),4)

    def test_payload_conflict(self):
        self.c.execute(self.payload)
        different = dict(self.payload, event_count=999)
        with self.assertRaises(ValueError):
            self.c.execute(different)

    def test_bad_energy(self):
        p = dict(self.payload, total_energy_wh=-1)
        self.assertEqual(votes(p), (False,False))


if __name__ == "__main__":
    unittest.main()
