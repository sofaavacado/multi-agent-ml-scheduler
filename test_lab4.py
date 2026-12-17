import unittest
from lab4 import run, SCENARIOS, LOADS, control, RECOVERY
from lab3 import generate_conflict
from mas import simulate, Job, NodeSpec

SAFETY = ('violations','mismatch','premature_ticks','unfinished','overlaps',
          'duplicate_starts','multiple_bookings','overlapping_job_bookings','late_finishes')

class ReliabilityTests(unittest.TestCase):
    def assert_safe(self, m):
        self.assertFalse(m['error'])
        for k in SAFETY:
            self.assertEqual(m[k],0,k)

    def test_scenarios(self):
        for mode in ('central','cnp'):
            for delay in (0,1):
                for load in LOADS:
                    for seed in range(3):
                        jobs,nodes=generate_conflict(load,seed)
                        for scenario in SCENARIOS:
                            with self.subTest(mode=mode,delay=delay,load=load,seed=seed,scenario=scenario):
                                b,_=run(jobs,nodes,mode,scenario,True,delay)
                                self.assert_safe(b)
                                if scenario=='normal':
                                    a,_=run(jobs,nodes,mode,scenario,False,delay)
                                    self.assertEqual(a,b)
                                    base=simulate(jobs,nodes,mode,delay,'slack')[0]
                                    self.assertEqual(b['valid'],base['completed'])
                                    self.assertEqual(b['messages'],base['messages'])
                                    self.assertAlmostEqual(b['coordination_cost'],base['coordination_cost'])

    def test_control_original_faults(self):
        for mode in ('central','cnp'):
            for delay in (0,1):
                for scenario,key in [('silence','unfinished'),('false_ack','mismatch'),
                                     ('wrong_duration','violations'),('forged_finish','premature_ticks')]:
                    a,_=run(*control(),mode,scenario,False,delay)
                    b,_=run(*control(),mode,scenario,True,delay)
                    self.assertTrue(a['injected'] and b['injected'])
                    self.assertGreater(a[key],0)
                    self.assert_safe(b)

    def test_no_duplicate_after_lost_messages(self):
        for mode in ('central','cnp'):
            for delay in (0,1):
                for scenario in ('lost_ack','disconnect','lost_finish'):
                    a,ta=run(*control(),mode,scenario,False,delay)
                    b,tb=run(*control(),mode,scenario,True,delay)
                    self.assertEqual(a['duplicate_starts'],1)
                    self.assertEqual(a['multiple_bookings'],1)
                    self.assertEqual(a['valid'],2)  # доля сама по себе не выявляет дубль
                    self.assert_safe(b)
                    self.assertEqual(b['valid'],2)
                    self.assertGreater(b['queries'],0)
                    self.assertEqual(b['retries'],0)
                    self.assertTrue(any(e['event']=='status_query' for e in tb['events']))
                    self.assertTrue(any(e['event']=='status_verified' for e in tb['events']))

    def test_confirmed_failure_allows_retry(self):
        for mode in ('central','cnp'):
            for delay in (0,1):
                b,t=run(*control(),mode,'start_failure',True,delay)
                self.assert_safe(b)
                self.assertEqual(b['valid'],2)
                self.assertEqual(b['retries'],1)
                self.assertEqual(b['confirmed_nonexecution'],1)
                fail=next(e for e in t['events'] if e['event']=='status_verified' and e['status']=='failed')
                again=next(e for e in t['events'] if e['event']=='retry_enqueued')
                self.assertLessEqual(fail['time'],again['time'])
                self.assertEqual(sum(h['status']=='failed' for h in t['physical']),1)

    def test_retry_not_allowed_after_deadline(self):
        for delay in (0,1):
            jobs=[Job(1,0,8,5,5+4*delay)]
            b,t=run(jobs,[NodeSpec(1,8)],'cnp','start_failure',True,delay)
            self.assert_safe(b)
            self.assertEqual(b['valid'],0)
            self.assertEqual(b['confirmed_nonexecution'],1)
            self.assertEqual(b['retries'],0)
            self.assertEqual(t['records'][1]['status'],'expired')

    def test_disconnect_recovery(self):
        b,t=run(*control(),'cnp','disconnect',True,1)
        self.assert_safe(b)
        self.assertGreaterEqual(b['queries'],2)
        self.assertTrue(any(e['event']=='link_up' for e in t['events']))
        self.assertTrue(any(m['kind']=='STATUS_REQUEST' and m.get('outcome')=='dropped' for m in t['messages']))

if __name__=='__main__': unittest.main()
