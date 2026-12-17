import unittest
import csv
from pathlib import Path
from mas import Job, NodeSpec, simulate, priority_key
from lab3 import generate_conflict, evaluate, group
from experiments import generate

class ConflictTests(unittest.TestCase):
    def test_control(self):
        jobs,nodes=generate_conflict('control',0)
        for mode in ('central','cnp'):
            a,ra,_,_=evaluate(jobs,nodes,mode,0,'fifo')
            b,rb,_,audit=evaluate(jobs,nodes,mode,0,'slack')
            self.assertEqual((a['completed'],b['completed']),(1,2))
            self.assertEqual((rb[2]['start'],rb[2]['end'],rb[1]['start'],rb[1]['end']),(0,10,10,20))
            self.assertEqual(ra[2]['status'],'expired')
            self.assertEqual((audit[0]['selected'],audit[0]['fifo_choice']),(2,1))

    def test_control_delay(self):
        jobs,nodes=generate_conflict('control_delay',0)
        for mode in ('central','cnp'):
            a,_,_,_=evaluate(jobs,nodes,mode,1,'fifo')
            b,rb,_,_=evaluate(jobs,nodes,mode,1,'slack')
            self.assertEqual((a['completed'],b['completed']),(1,2))
            self.assertEqual((rb[2]['start'],rb[1]['start']),(4,14))

    def test_unreachable_not_prioritized(self):
        impossible=Job(1,0,8,10,10); feasible=Job(2,0,8,10,14)
        self.assertLess(priority_key(feasible,0,1,'slack'),priority_key(impossible,0,1,'slack'))
        for mode in ('central','cnp'):
            a,_,_,_=evaluate([impossible,feasible],[NodeSpec(1,8)],mode,1,'fifo')
            b,rb,_,_=evaluate([impossible,feasible],[NodeSpec(1,8)],mode,1,'slack')
            self.assertEqual((a['completed'],b['completed']),(0,1))
            self.assertEqual(rb[2]['end'],14)

    def test_tie(self):
        a=Job(2,0,8,5,12); b=Job(1,0,8,5,12); c=Job(3,1,8,5,12)
        self.assertEqual([j.id for j in sorted([a,c,b],key=lambda j:priority_key(j,1,0,'slack'))],[1,2,3])

    def test_metrics_and_constraints(self):
        for scenario in ('single','heterogeneous','staggered'):
            jobs,nodes=generate_conflict(scenario,5)
            self.assertEqual(sum(group(j)=='urgent' for j in jobs),15)
            for delay in (0,1):
                for policy in ('fifo','slack'):
                    a,ra,_,_=evaluate(jobs,nodes,'central',delay,policy)
                    b,rb,_,_=evaluate(jobs,nodes,'cnp',delay,policy)
                    self.assertEqual(ra,rb)
                    self.assertEqual(a['completed'],a['urgent_completed']+a['flexible_completed'])
                    self.assertEqual((a['overlaps'],a['duplicate_starts'],a['late_finishes']),(0,0,0))
                    if a['jain'] is not None: self.assertTrue(.5<=a['jain']<=1.00000000001)

    def test_no_completion(self):
        m,_,_,_=evaluate([Job(1,0,8,10,10),Job(2,0,8,10,20)],[NodeSpec(1,8,False)],'central',0,'slack')
        self.assertIsNone(m['jain']); self.assertIsNone(m['urgent_wait']); self.assertIsNone(m['flexible_wait'])

    def test_no_preemption(self):
        # Уже подтверждённая бронь не отменяется ради поздней срочной заявки.
        for mode in ('central','cnp'):
            _,r,_,_=evaluate([Job(1,0,8,10,20),Job(2,1,8,5,6)],[NodeSpec(1,8)],mode,0,'slack')
            self.assertEqual(r[1]['end'],10); self.assertEqual(r[2]['status'],'expired')

    def test_lr2_regression(self):
        # Сверка всех 480 исходных результатов с сохранённой таблицей ЛР2.
        path=Path(__file__).parent/'results'/'runs.csv'
        with path.open(encoding='utf-8-sig') as f:
            for row in csv.DictReader(f):
                jobs,nodes=generate(row['scenario'],int(row['seed']))
                metrics,_,_=simulate(jobs,nodes,row['mode'],int(row['delay']))
                for k,v in metrics.items():
                    if v is None: self.assertEqual(row[k],'')
                    else: self.assertAlmostEqual(v,float(row[k]),places=9)

if __name__=='__main__': unittest.main()
