import unittest
from mas import Job, NodeSpec, simulate, earliest, Bus, Node, Message
from experiments import generate

class Tests(unittest.TestCase):
    def test_gap(self):
        self.assertEqual(earliest([(0,3),(8,12)],0,5,8),3)
        self.assertIsNone(earliest([(0,3),(8,12)],0,6,8))

    def test_lr1_example(self):
        jobs=[Job(1,0,12,30,50)]
        specs=[NodeSpec(1,16,occupied=((0,20),)),NodeSpec(2,24,occupied=((0,10),))]
        for mode in ('central','cnp'):
            for delay in (0,1):
                _,r,_=simulate(jobs,specs,mode,delay)
                self.assertEqual((r[1]['node'],r[1]['start'],r[1]['end']),('U2',10,40))

    def test_tie_and_memory(self):
        jobs=[Job(1,0,8,5,5),Job(2,0,24,5,5)]
        for mode in ('central','cnp'):
            m,r,_=simulate(jobs,[NodeSpec(2,24),NodeSpec(1,8)],mode)
            self.assertEqual(m['completed'],2)
            self.assertEqual(r[1]['node'],'U1')

    def test_delay_and_deadline(self):
        for mode in ('central','cnp'):
            m,r,_=simulate([Job(1,0,8,5,9)],[NodeSpec(1,8)],mode,1)
            self.assertEqual((r[1]['start'],r[1]['end']),(4,9))
            m,r,_=simulate([Job(1,0,8,5,8)],[NodeSpec(1,8)],mode,1)
            self.assertEqual(m['completed'],0)
            self.assertIsNone(m['avg_wait'])

    def test_adjacent(self):
        for mode in ('central','cnp'):
            _,r,log=simulate([Job(1,0,8,5,10),Job(2,0,8,5,10)],[NodeSpec(1,8)],mode)
            self.assertEqual((r[1]['end'],r[2]['start']),(5,5))
            events=[m['kind'] for m in log if m['sent']==5]
            self.assertLess(events.index('FINISH'),events.index('START'))

    def test_duplicate_and_overlap(self):
        bus=Bus(0); n=Node(NodeSpec(1,8),bus)
        payload=dict(id=1,r=0,m=8,p=5,d=10,start=0,end=5)
        msg=Message('D','U1','BOOK',1,1,payload)
        n.receive(msg); n.receive(msg)
        self.assertEqual(len(n.bookings),1)
        self.assertEqual([x['kind'] for x in bus.log],['ACK','ACK'])
        n.receive(Message('D','U1','BOOK',2,1,dict(payload,id=2)))
        self.assertEqual(bus.log[-1]['payload']['reason'],'overlap')

    def test_unavailable(self):
        for mode in ('central','cnp'):
            m,_,_=simulate([Job(1,0,8,5,9)],[NodeSpec(1,8,False)],mode)
            self.assertEqual(m['completed'],0)

    def test_paired_assignments(self):
        jobs,nodes=generate('dense',17)
        for delay in (0,1):
            a,ra,_=simulate(jobs,nodes,'central',delay)
            b,rb,_=simulate(jobs,nodes,'cnp',delay)
            self.assertEqual(ra,rb)
            self.assertGreaterEqual(b['messages'],a['messages'])

if __name__=='__main__': unittest.main()
