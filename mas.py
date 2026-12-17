"""Минутная модель МАС: диспетчер, агенты GPU и очередь сообщений."""
from dataclasses import dataclass, asdict
from collections import Counter
import heapq
import json
from statistics import mean


@dataclass(frozen=True)
class Job:
    id: int
    r: int
    m: int
    p: int
    d: int


@dataclass(frozen=True)
class NodeSpec:
    id: int
    memory: int
    available: bool = True
    occupied: tuple = ()  # внешние занятые интервалы [start, end)


@dataclass(frozen=True)
class Message:
    sender: str
    receiver: str
    kind: str
    job: int
    attempt: int
    data: dict


def earliest(calendar, lower, duration, deadline):
    """Первый свободный полуоткрытый интервал; None, если срок недостижим."""
    s = lower
    for a, b in sorted(calendar):
        if b <= s:
            continue
        if s + duration <= a:
            break
        s = max(s, b)
    return s if s + duration <= deadline else None


class Bus:
    def __init__(self, delay):
        self.delay = delay
        self.queue = []
        self.log = []
        self.agents = {}
        self.now = 0

    def send(self, sender, receiver, kind, job, attempt, **data):
        msg = Message(sender, receiver, kind, job, attempt, data)
        seq = len(self.log)
        size = len(json.dumps(asdict(msg), ensure_ascii=False, sort_keys=True,
                              separators=(',', ':')).encode('utf-8'))
        self.log.append(dict(seq=seq, sent=self.now, delivered=self.now+self.delay,
                             sender=sender, receiver=receiver, kind=kind, job=job,
                             attempt=attempt, bytes=size, payload=data))
        heapq.heappush(self.queue, (self.now+self.delay, seq, msg))

    def drain(self):
        while self.queue and self.queue[0][0] <= self.now:
            _, _, msg = heapq.heappop(self.queue)
            self.agents[msg.receiver].receive(msg)


class Node:
    def __init__(self, spec, bus):
        self.spec = spec
        self.name = f'U{spec.id}'
        self.bus = bus
        self.bookings = {}  # job -> (start, end, attempt)
        self.responses = {}  # (job, attempt) -> (kind, payload)
        self.running = None
        self.started = {}
        self.finished = {}

    def calendar(self):
        return sorted([*(tuple(x) for x in self.spec.occupied), *((s, e) for s, e, _ in self.bookings.values())])

    def reply(self, msg, kind, **payload):
        self.bus.send(self.name, 'D', kind, msg.job, msg.attempt, **payload)

    def receive(self, msg):
        t, L = self.bus.now, self.bus.delay
        data = msg.data
        if msg.kind == 'STATE_REQUEST':
            self.reply(msg, 'STATE', available=self.spec.available,
                       calendar=[(s,e) for s,e in self.calendar() if e > t])
        elif msg.kind == 'CFP':
            # После CFP: PROPOSE -> ACCEPT -> ACK. Старт не раньше доставки ACK.
            s = earliest(self.calendar(), t+3*L, data['p'], data['d']) if (
                self.spec.available and data['m'] <= self.spec.memory) else None
            if s is None:
                self.reply(msg, 'REFUSE', reason='no_slot')
            else:
                self.reply(msg, 'PROPOSE', start=s, end=s+data['p'])
        elif msg.kind in ('BOOK', 'ACCEPT_PROPOSAL'):
            key = (msg.job, msg.attempt)
            if key not in self.responses:
                s, e = data['start'], data['end']
                reason = None
                if msg.job in self.bookings: reason = 'already_booked'
                elif not self.spec.available: reason = 'unavailable'
                elif data['m'] > self.spec.memory: reason = 'memory'
                elif s < max(t+L, data['r']) or e != s+data['p'] or e > data['d']: reason = 'time'
                elif any(s < b and a < e for a,b in self.calendar()): reason = 'overlap'
                if reason:
                    self.responses[key] = ('NACK', {'reason': reason})
                else:
                    self.bookings[msg.job] = (s, e, msg.attempt)
                    self.responses[key] = ('ACK', {'start': s, 'end': e})
            kind, payload = self.responses[key]
            self.reply(msg, kind, **payload)
        elif msg.kind == 'REJECT_PROPOSAL':
            pass  # предложение не резервирует ресурс
        else:
            raise ValueError(msg.kind)

    def finish(self):
        t = self.bus.now
        if self.running is not None:
            j = self.running
            _, e, attempt = self.bookings[j]
            if e == t:
                self.running = None
                self.finished[j] = t
                self.bus.send(self.name, 'D', 'FINISH', j, attempt, time=t)

    def start(self):
        t = self.bus.now
        for j, (s, e, attempt) in self.bookings.items():
            if s == t and j not in self.started:
                assert self.running is None
                self.running = j
                self.started[j] = t
                self.bus.send(self.name, 'D', 'START', j, attempt, time=t)


def priority_key(job, now, delay, policy):
    """FIFO ЛР2 или минимальный остаточный запас до дедлайна (ЛР3)."""
    if policy == 'fifo':
        return (job.r, job.id)
    if policy == 'slack':
        slack = job.d - now - job.p - 4*delay
        # Отрицательный запас означает, что даже свободный GPU уже не поможет.
        # Такие заявки не должны вытеснять ещё выполнимые.
        return (slack < 0, max(0, slack), job.r, job.id)
    raise ValueError('policy: fifo/slack')


class Dispatcher:
    def __init__(self, jobs, specs, bus, mode, policy='fifo', audit=None):
        self.jobs = {j.id:j for j in jobs}
        self.specs = {f'U{s.id}':s for s in specs}
        self.bus = bus
        self.mode = mode
        self.policy = policy
        self.audit = audit
        self.records = {j.id:dict(status='new', node=None, start=None, end=None) for j in jobs}
        self.retry = {}
        self.attempt = Counter()
        self.active = None
        self.snapshots = {}

    def step(self):
        t = self.bus.now
        for j in self.jobs.values():
            rec = self.records[j.id]
            if rec['status'] == 'new' and j.r <= t:
                rec['status'] = 'waiting'
            if rec['status'] == 'waiting' and t+j.p > j.d:
                rec['status'] = 'expired'
        if self.active is not None:
            return False
        pending = [j for j in self.jobs.values() if self.records[j.id]['status']=='waiting'
                   and self.retry.get(j.id,0) <= t]
        if not pending:
            return False
        j = min(pending, key=lambda j: priority_key(j, t, self.bus.delay, self.policy))
        if self.audit is not None and len(pending) > 1:
            # Потенциальная конкуренция: обе заявки могут претендовать на один узел
            # и их оставшиеся окна выполнения пересекаются. Это не факт двойной брони.
            shared = sorted(k.id for k in pending if k.id != j.id
                            and any(s.available and max(j.m,k.m) <= s.memory
                                    for s in self.specs.values())
                            and t < min(j.d,k.d))
            if shared:
                baseline = min(pending, key=lambda k: priority_key(k,t,self.bus.delay,'fifo'))
                self.audit.append(dict(time=t, selected=j.id, fifo_choice=baseline.id,
                    competitors=shared, pending=[dict(id=k.id, slack=k.d-t-k.p-4*self.bus.delay)
                    for k in sorted(pending,key=lambda k: priority_key(k,t,self.bus.delay,self.policy))]))
        self.attempt[j.id] += 1
        a = self.attempt[j.id]
        candidates = [name for name,s in self.specs.items() if j.m <= s.memory]
        if not candidates:
            self.retry[j.id] = t+1
            return True
        self.active = dict(job=j.id, attempt=a, phase='collect', expected=set(candidates), replies={})
        self.records[j.id]['status'] = 'collecting'
        for name in candidates:
            if self.mode == 'central':
                self.bus.send('D',name,'STATE_REQUEST',j.id,a)
            else:
                self.bus.send('D',name,'CFP',j.id,a,**asdict(j))
        return True

    def defer(self, j):
        self.records[j]['status'] = 'waiting'
        self.retry[j] = self.bus.now+1
        self.active = None

    def receive(self, msg):
        rec = self.records[msg.job]
        if msg.kind in ('START','FINISH'):
            assert rec['node'] == msg.sender
            rec['status'] = 'running' if msg.kind=='START' else 'finished'
            return
        a = self.active
        if a is None or (msg.job,msg.attempt)!=(a['job'],a['attempt']):
            return
        j = self.jobs[msg.job]
        if a['phase']=='collect' and msg.kind in ('STATE','PROPOSE','REFUSE'):
            a['replies'][msg.sender] = msg
            if msg.kind == 'STATE':
                self.snapshots[msg.sender] = msg.data
            if set(a['replies']) != a['expected']:
                return
            lower = self.bus.now + 2*self.bus.delay
            options = []
            for name, reply in a['replies'].items():
                data = reply.data
                if reply.kind == 'STATE':
                    s = earliest(data['calendar'],lower,j.p,j.d) if data['available'] else None
                elif reply.kind == 'PROPOSE':
                    s = data['start'] if data['start'] >= lower and data['end'] <= j.d else None
                else:
                    s = None
                if s is not None:
                    spec = self.specs[name]
                    options.append((s+j.p,spec.memory,spec.id,name,s))
            best = min(options) if options else None
            if self.mode=='cnp':
                for name, reply in a['replies'].items():
                    if reply.kind=='PROPOSE' and (best is None or name!=best[3]):
                        self.bus.send('D',name,'REJECT_PROPOSAL',j.id,msg.attempt)
            if best is None:
                self.defer(j.id)
                return
            e, _, _, name, s = best
            a.update(phase='booking', winner=name)
            rec['status'] = 'booking'
            self.bus.send('D',name,'BOOK' if self.mode=='central' else 'ACCEPT_PROPOSAL',
                          j.id,msg.attempt,**asdict(j),start=s,end=e)
        elif a['phase']=='booking' and msg.sender==a['winner']:
            if msg.kind=='ACK':
                rec.update(status='reserved',node=msg.sender,start=msg.data['start'],end=msg.data['end'])
                self.active = None
            elif msg.kind=='NACK':
                self.defer(j.id)


def simulate(jobs, specs, mode='central', delay=0, policy='fifo', audit=None):
    if policy not in ('fifo','slack'):
        raise ValueError('policy: fifo/slack')
    if mode not in ('central','cnp') or delay not in (0,1):
        raise ValueError('mode: central/cnp; delay: 0/1')
    if not jobs or not specs or len({j.id for j in jobs})!=len(jobs) or len({s.id for s in specs})!=len(specs):
        raise ValueError('Нужны непустые списки и уникальные ID')
    if any(j.r<0 or j.m<=0 or j.p<=0 or j.d<j.r for j in jobs):
        raise ValueError('Некорректная заявка')
    bus = Bus(delay)
    nodes = [Node(s,bus) for s in specs]
    d = Dispatcher(jobs,specs,bus,mode,policy,audit)
    bus.agents = {'D':d, **{n.name:n for n in nodes}}
    # После последнего дедлайна оставляем время на завершение протокола и доставку статусов.
    for t in range(max(j.d for j in jobs)+4*delay+3):
        bus.now = t
        for n in nodes: n.finish()
        bus.drain()
        while d.step(): bus.drain()
        for n in nodes: n.start()
        bus.drain()
        if all(r['status'] in ('finished','expired') for r in d.records.values()) and not bus.queue:
            break
    assert not bus.queue and d.active is None
    assert all(r['status'] in ('finished','expired') for r in d.records.values())
    # Проверяем физическое выполнение, а не только записи диспетчера.
    done = {}
    for n in nodes:
        intervals = n.calendar()
        assert all(b<=c for (a,b),(c,e) in zip(intervals,intervals[1:]))
        for j,(s,e,_) in n.bookings.items():
            job = d.jobs[j]
            assert j not in done and n.started[j]==s and n.finished[j]==e
            assert job.m<=n.spec.memory and job.r<=s and e==s+job.p<=job.d
            assert d.records[j]['status']=='finished'
            done[j] = (s,e)
    waits = [s-d.jobs[j].r for j,(s,e) in done.items()]
    coordination = [m for m in bus.log if m['kind'] not in ('START','FINISH')]
    total_bytes = sum(m['bytes'] for m in coordination)
    makespan = max((e for s,e in done.values()), default=None)
    if makespan is not None: makespan -= min(j.r for j in jobs)
    metrics = dict(completed=len(done), total=len(jobs), completion_rate=len(done)/len(jobs),
                   avg_wait=mean(waits) if waits else None, makespan=makespan,
                   messages=len(bus.log), coordination_messages=len(coordination),
                   coordination_bytes=total_bytes,
                   coordination_cost=len(coordination)+total_bytes/1024,
                   attempts=sum(d.attempt.values()))
    return metrics, d.records, bus.log
