"""ЛР4: инъекции отказов и восстановление поверх протоколов ЛР3."""
import argparse
import csv
import json
from collections import Counter, defaultdict
from dataclasses import asdict
from pathlib import Path
from statistics import mean, stdev
from mas import Bus, Node, Dispatcher, Job, NodeSpec, priority_key
from lab3 import generate_conflict

SCENARIOS = ('normal', 'silence', 'false_ack', 'wrong_duration', 'forged_finish',
             'lost_ack', 'disconnect', 'lost_finish', 'start_failure')
LOADS = ('single', 'heterogeneous', 'staggered')
RECOVERY = ('lost_ack', 'disconnect', 'lost_finish', 'start_failure')
BOOK = ('BOOK', 'ACCEPT_PROPOSAL')
STATUS = ('START', 'FINISH')


class FaultBus(Bus):
    """Транспортная модель. Исходящие контракты D сохраняются до инъекции."""
    def __init__(self, delay, scenario, protected, jobs):
        super().__init__(delay)
        self.scenario, self.protected = scenario, protected
        self.jobs = {j.id: j for j in jobs}
        self.events = []
        self.injected = False
        self.contracts = {}
        self.cut = None
        self.failure_used = False

    def event(self, event_type, **data):
        self.events.append(dict(time=self.now, event=event_type, **data))

    def drop(self, sender, receiver, kind, job, attempt, data, outcome='dropped'):
        super().send(sender, receiver, kind, job, attempt, **data)
        # Только что добавленное сообщение имеет максимальный seq при фиксированном L.
        # Удаляем по seq, а не по позиции в heap.
        seq = self.log[-1]['seq']
        import heapq
        self.queue = [entry for entry in self.queue if entry[1] != seq]
        heapq.heapify(self.queue)
        self.log[-1].update(delivered=None, outcome=outcome)

    def send(self, sender, receiver, kind, job, attempt, **data):
        fault = self.scenario
        if sender == 'D' and kind in BOOK:
            self.contracts.setdefault((job, attempt), dict(node=receiver, **data))
        if self.cut and self.now < self.cut[1] and self.cut[0] in (sender, receiver):
            self.event('link_drop', sender=sender, receiver=receiver, kind=kind, job=job, attempt=attempt)
            self.drop(sender, receiver, kind, job, attempt, data)
            return
        hit = (fault == 'silence' and sender == 'U1' and kind in ('STATE','PROPOSE','REFUSE')) or (not self.injected and (
            (fault in ('false_ack','lost_ack','disconnect') and kind == 'ACK') or
            (fault == 'wrong_duration' and kind in BOOK) or
            (fault == 'forged_finish' and kind == 'START') or
            (fault == 'lost_finish' and kind == 'FINISH')))
        if hit:
            self.injected = True
            self.event('injection', scenario=fault, sender=sender, receiver=receiver, kind=kind,
                       job=job, attempt=attempt, payload=dict(data))
            if fault in ('silence','lost_ack','lost_finish'):
                self.drop(sender, receiver, kind, job, attempt, data)
                return
            if fault == 'disconnect':
                # ACK доставляется; последующие сообщения на этом канале теряются.
                self.cut = (sender, data['end'] + 4)
                self.event('link_down', node=sender, until=self.cut[1], job=job)
            if fault == 'false_ack':
                data['end'] += 1
            if fault == 'wrong_duration':
                data['p'] += 1; data['end'] += 1; data['d'] += 1
            if fault == 'forged_finish':
                super().send(sender, receiver, kind, job, attempt, **data)
                super().send(sender, receiver, 'FINISH', job, attempt, time=self.now)
                return
        if self.protected and kind in BOOK:
            j = self.jobs[job]
            if any(data.get(k) != v for k,v in asdict(j).items()):
                self.event('blocked_payload', job=job, attempt=attempt)
                self.drop(sender, receiver, kind, job, attempt, data, 'blocked')
                super().send(receiver, sender, 'NACK', job, attempt, reason='integrity')
                return
        super().send(sender, receiver, kind, job, attempt, **data)


class JournalNode(Node):
    """Локальный журнал попыток; запрос статуса не меняет календарь."""
    def __init__(self, spec, bus):
        super().__init__(spec, bus)
        self.history = {}  # (job, attempt) -> интервал и реальные события

    def receive(self, msg):
        key = (msg.job, msg.attempt)
        if msg.kind == 'STATUS_REQUEST':
            h = self.history.get(key)
            status = h['status'] if h else 'absent'
            payload = dict(status=status, observed=self.bus.now)
            if h:
                payload.update(start=h['start'], end=h['end'])
            self.reply(msg, 'STATUS_REPLY', **payload)
            self.bus.event('local_status', node=self.name, job=msg.job, attempt=msg.attempt, status=status)
            return
        super().receive(msg)
        if msg.kind in BOOK and key not in self.history:
            b = self.bookings.get(msg.job)
            if b and b[2] == msg.attempt:
                self.history[key] = dict(start=b[0], end=b[1], status='reserved', started=None, finished=None)
                self.bus.event('local_book', node=self.name, job=msg.job, attempt=msg.attempt, start=b[0], end=b[1])

    def start(self):
        t = self.bus.now
        if self.bus.scenario == 'start_failure' and not self.bus.failure_used:
            for j,(s,e,a) in list(self.bookings.items()):
                if s == t and j not in self.started:
                    self.bus.failure_used = self.bus.injected = True
                    self.history[j,a]['status'] = 'failed'
                    del self.bookings[j]  # отказ до запуска, бронь освобождена
                    self.bus.event('injection', scenario='start_failure', node=self.name, job=j, attempt=a, start=s, end=e)
                    break
        before = set(self.started)
        super().start()
        for j in set(self.started) - before:
            _,_,a = self.bookings[j]
            self.history[j,a].update(status='running', started=t)
            self.bus.event('local_start', node=self.name, job=j, attempt=a)

    def finish(self):
        before = set(self.finished)
        super().finish()
        for j in set(self.finished) - before:
            _,_,a = self.bookings[j]
            self.history[j,a].update(status='finished', finished=self.bus.now)
            self.bus.event('local_finish', node=self.name, job=j, attempt=a)


class RecoveryDispatcher(Dispatcher):
    """Одинаковый планировщик ЛР3, дополнительные правила при неопределённости.

    Без защиты в сценариях потерь используется наивный повтор после тайм-аута.
    С защитой повтор допускается только после отрицательного ответа владельца брони.
    """
    def __init__(self, jobs, specs, bus, mode, protected):
        super().__init__(jobs, specs, bus, mode, 'slack')
        self.protected = protected
        self.monitor = {}  # job -> исходный контракт и таймеры
        self.excluded = {}  # временная изоляция при потере ответов
        self.avoid = {}  # наивный повтор предпочитает другой узел

    def reset_job(self, j, reason):
        self.bus.event(reason, job=j, attempt=self.attempt[j])
        if self.active and self.active['job'] == j:
            self.active = None
        contract = self.monitor.pop(j, None)
        job = self.jobs[j]
        possible = self.bus.now + 1 + 4*self.bus.delay + job.p <= job.d
        self.records[j].update(status='waiting' if possible else 'expired', node=None, start=None, end=None)
        self.retry[j] = self.bus.now + 1
        if possible:
            self.bus.event('retry_enqueued', job=j, attempt=self.attempt[j], verified=self.protected)
            if not self.protected and contract:
                self.avoid[j] = contract['node']
        else:
            self.bus.event('retry_deadline', job=j, attempt=self.attempt[j])

    def query(self, j, c):
        t, L = self.bus.now, self.bus.delay
        c['query_sent'] = t
        c['next_query'] = t + 2*L + 1
        self.bus.event('status_query', job=j, attempt=c['attempt'], node=c['node'])
        self.bus.send('D', c['node'], 'STATUS_REQUEST', j, c['attempt'])

    def step(self):
        t, L = self.bus.now, self.bus.delay
        a = self.active
        if self.protected:
            # Повторный допуск после cooldown; постоянное молчание снова выявляется.
            for name,(spec,until) in list(self.excluded.items()):
                if t >= until:
                    self.specs[name] = spec
                    del self.excluded[name]
                    self.bus.event('node_readmitted', node=name)
            if a and a['phase'] == 'collect' and t >= a.get('timeout', float('inf')):
                missing = a['expected'] - set(a['replies'])
                self.bus.event('collect_timeout', job=a['job'], missing=sorted(missing))
                for name in sorted(missing):
                    if name in self.specs:
                        self.excluded[name] = (self.specs.pop(name), t+8)
                self.defer(a['job'])
        for j,c in list(self.monitor.items()):
            rec = self.records[j]
            if rec['status'] == 'finished':
                self.monitor.pop(j, None)
                continue
            if not self.protected:
                if t >= c['end'] + L + 1:
                    self.reset_job(j, 'blind_retry_timeout')
                continue
            # При потере ACK освобождается диспетчер, но не заявка.
            if rec['status'] == 'booking' and t >= c['ack_due']:
                self.bus.event('booking_timeout', job=j, attempt=c['attempt'])
                rec.update(status='unknown', node=c['node'], start=c['start'], end=c['end'])
                if self.active and self.active['job'] == j:
                    self.active = None
                c['next_query'] = t
            if rec['status'] in ('reserved','running') and t >= c['end'] + L + 1:
                self.bus.event('finish_timeout', job=j, attempt=c['attempt'])
                rec['status'] = 'unknown'
                c['next_query'] = t
            if rec['status'] == 'unknown' and t >= c.get('next_query', t):
                self.query(j,c)
        # Наивная стратегия при повторе предпочитает другой совместимый узел.
        # Выбор заявки и остальная логика ЛР3 сохраняются.
        original = self.specs
        if not self.protected and self.active is None:
            pending = [j for j in self.jobs.values() if self.records[j.id]['status'] in ('new','waiting')
                       and j.r <= t and t+j.p <= j.d and self.retry.get(j.id,0) <= t]
            if pending:
                j = min(pending, key=lambda x: priority_key(x,t,L,self.policy))
                old = self.avoid.get(j.id)
                if old and any(name != old and spec.memory >= j.m for name,spec in original.items()):
                    self.specs = {name:spec for name,spec in original.items() if name != old}
        try:
            result = super().step()
        finally:
            self.specs = original
        if self.protected and self.active and self.active['phase'] == 'collect':
            self.active.setdefault('timeout', t+2*L+1)
        return result

    def receive(self, msg):
        j, t, L = msg.job, self.bus.now, self.bus.delay
        rec = self.records[j]; a = self.active; c = self.monitor.get(j)
        matches = c and (msg.sender, msg.attempt) == (c['node'],c['attempt'])
        if msg.kind == 'STATUS_REPLY':
            if not self.protected or not matches or rec['status'] != 'unknown':
                return
            data = msg.data; status = data.get('status')
            if not c.get('query_sent', -1) <= data.get('observed', -2) <= t:
                return
            if status != 'absent' and (data.get('start'),data.get('end')) != (c['start'],c['end']):
                self.bus.event('status_mismatch', job=j, attempt=msg.attempt)
                return
            self.bus.event('status_verified', job=j, attempt=msg.attempt, status=status)
            if status in ('absent','failed'):
                self.reset_job(j, 'verified_retry')
            elif status == 'finished' and data['observed'] >= c['end']:
                rec.update(status='finished', node=c['node'], start=c['start'], end=c['end'])
                self.monitor.pop(j,None)
            elif status in ('reserved','running'):
                rec.update(status=status, node=c['node'], start=c['start'], end=c['end'])
            return
        if msg.kind in STATUS:
            if not self.protected:
                # Наивный контроллер не может привязать статус без ACK.
                if rec['node'] != msg.sender or msg.attempt != self.attempt[j]:
                    self.bus.event('unmatched_status', job=j, kind=msg.kind, attempt=msg.attempt)
                    return
                super().receive(msg)
                return
            expected_time = c['start' if msg.kind == 'START' else 'end'] if matches else None
            if not matches or msg.data.get('time') != expected_time or t < expected_time:
                self.bus.event('blocked_status', job=j, kind=msg.kind, attempt=msg.attempt)
                return
            if rec['status'] == 'booking':
                # Сохраняем подлинные по форме события до подтверждения контракта.
                c.setdefault('pending', []).append(msg)
                return
            if msg.kind == 'START' and rec['status'] in ('reserved','unknown'):
                rec['status'] = 'running'
            elif msg.kind == 'FINISH' and rec['status'] in ('reserved','running','unknown'):
                rec['status'] = 'finished'
                self.monitor.pop(j,None)
            else:
                self.bus.event('blocked_status', job=j, kind=msg.kind, attempt=msg.attempt)
            return
        if msg.kind == 'ACK' and matches and self.protected:
            if (msg.data.get('start'),msg.data.get('end')) != (c['start'],c['end']):
                self.bus.event('ack_mismatch', job=j, attempt=msg.attempt)
                if not c.get('retried_ack'):
                    c['retried_ack'] = True
                    payload = {k:v for k,v in self.bus.contracts[j,msg.attempt].items() if k != 'node'}
                    self.bus.send('D',msg.sender,BOOK[0 if self.mode=='central' else 1],j,msg.attempt,**payload)
                    c['ack_due'] = t+2*L+1
                return
            if rec['status'] == 'unknown':
                rec.update(status='reserved',node=c['node'],start=c['start'],end=c['end'])
                return
        pending = list(c.get('pending',[])) if c and msg.kind == 'ACK' else []
        # Базовая логика сбора, выбора и резервирования не переписывается.
        super().receive(msg)
        if msg.kind == 'NACK' and matches and rec['status'] == 'waiting':
            self.monitor.pop(j,None)
        if self.active and self.active['phase'] == 'booking' and self.active['job'] not in self.monitor:
            key = (self.active['job'], self.active['attempt'])
            contract = self.bus.contracts[key]
            self.monitor[key[0]] = dict(node=contract['node'], start=contract['start'], end=contract['end'],
                                        attempt=key[1], ack_due=t+2*L+1)
        if pending and rec['status'] == 'reserved':
            c['pending'] = []
            for event in pending:
                self.receive(event)


def run(jobs, specs, mode, scenario, protected, delay=1):
    bus = FaultBus(delay, scenario, protected, jobs)
    nodes = [JournalNode(s,bus) for s in specs]
    # Для прежних воздействий исходный диспетчер ЛР3 неизменен.
    d = (RecoveryDispatcher(jobs,specs,bus,mode,protected) if protected or scenario in RECOVERY
         else Dispatcher(jobs,specs,bus,mode,'slack'))
    bus.agents = {'D':d, **{n.name:n for n in nodes}}
    premature = 0; error = ''
    # Достаточный хвост для восстановления временного разрыва и запросов статуса.
    horizon = max(j.d for j in jobs) + 24 + 4*delay
    for t in range(horizon+1):
        bus.now = t
        if bus.cut and t == bus.cut[1]:
            bus.event('link_up', node=bus.cut[0])
        try:
            for n in nodes: n.finish()
            bus.drain()
            while d.step(): bus.drain()
            for n in nodes: n.start()
            bus.drain()
        except (AssertionError,ValueError,KeyError) as exc:
            error = type(exc).__name__; bus.event('exception', error=error); break
        premature += sum(r['status']=='finished' and not any(j in n.finished for n in nodes) for j,r in d.records.items())
    histories = [dict(job=j, attempt=a, node=n.name, memory=n.spec.memory, **h)
                 for n in nodes for (j,a),h in n.history.items()]
    actual = defaultdict(list); all_books = defaultdict(list)
    starts = Counter(); violations = 0
    for h in histories:
        j = bus.jobs[h['job']]; all_books[j.id].append(h)
        if h['started'] is not None: starts[j.id] += 1
        if h['finished'] is not None: actual[j.id].append(h)
        violations += not (j.m <= h['memory'] and j.r <= h['start'] and h['end'] == h['start']+j.p <= j.d)
        if h['started'] is not None: violations += h['started'] != h['start']
        if h['finished'] is not None: violations += h['finished'] != h['end']
    def correct(j,h):
        return (j.m <= h['memory'] and j.r <= h['started'] == h['start'] and
                h['finished'] == h['end'] == h['start']+j.p <= j.d)
    valid = sum(any(correct(j,h) for h in actual[j.id]) for j in jobs)
    mismatch = sum((len(actual[j.id]) != 1 or not any((d.records[j.id]['node'],d.records[j.id]['start'],d.records[j.id]['end']) == (h['node'],h['start'],h['end']) for h in actual[j.id]))
                   if d.records[j.id]['status']=='finished' else bool(actual[j.id]) for j in jobs)
    # Не считаем освобождённую до запуска бронь второй действующей бронью.
    kept = {j:[h for h in hs if h['status']!='failed'] for j,hs in all_books.items()}
    overlap = lambda spans: sum(a<d and c<b for i,(a,b) in enumerate(spans) for c,d in spans[i+1:])
    overlaps = sum(overlap(n.calendar()) for n in nodes)
    coordination = [m for m in bus.log if m['kind'] not in STATUS]
    total_bytes = sum(m['bytes'] for m in coordination)
    waits = [h['started']-bus.jobs[h['job']].r for h in histories if h['started'] is not None]
    metrics = dict(total=len(jobs),valid=valid,rate=valid/len(jobs),violations=violations,mismatch=mismatch,
        premature_ticks=premature,unfinished=sum(r['status'] not in ('finished','expired') for r in d.records.values()),
        overlaps=overlaps,duplicate_starts=sum(max(0,n-1) for n in starts.values()),
        multiple_bookings=sum(max(0,len(hs)-1) for hs in kept.values()),
        overlapping_job_bookings=sum(overlap([(h['start'],h['end']) for h in hs]) for hs in kept.values()),
        late_finishes=sum(h['finished'] is not None and h['finished']>bus.jobs[h['job']].d for h in histories),
        messages=len(bus.log),coordination_messages=len(coordination),coordination_bytes=total_bytes,
        coordination_cost=len(coordination)+total_bytes/1024,
        dropped=sum(m.get('outcome')=='dropped' for m in bus.log),blocked=sum(m.get('outcome')=='blocked' for m in bus.log),
        queries=sum(m['kind']=='STATUS_REQUEST' for m in bus.log),
        retries=sum(e['event']=='retry_enqueued' for e in bus.events),
        confirmed_nonexecution=sum(e['event']=='verified_retry' for e in bus.events),
        avg_wait=mean(waits) if waits else None,
        makespan=max((h['finished'] for h in histories if h['finished'] is not None),default=min(j.r for j in jobs))-min(j.r for j in jobs) if valid or any(actual.values()) else None,
        error=error,injected=bus.injected)
    return metrics,dict(events=bus.events,messages=bus.log,records=d.records,physical=histories,
                        jobs=[asdict(j) for j in jobs],nodes=[asdict(s) for s in specs],horizon=horizon)


def write_csv(path, rows):
    with path.open('w',newline='',encoding='utf-8-sig') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)


def summarize(rows):
    groups=defaultdict(list)
    for r in rows:
        groups[tuple(r[k] for k in ('load','scenario','mode','delay','protected'))].append(r)
    result=[]
    for key,rs in groups.items():
        row=dict(zip(('load','scenario','mode','delay','protected'),key),runs=len(rs),injected=sum(r['injected'] for r in rs),errors=sum(bool(r['error']) for r in rs))
        for k in ('rate','violations','mismatch','premature_ticks','unfinished','overlaps','duplicate_starts','multiple_bookings','overlapping_job_bookings','late_finishes','messages','coordination_cost','dropped','blocked','queries','retries','confirmed_nonexecution','avg_wait','makespan'):
            vals=[r[k] for r in rs if r[k] is not None]
            row[k+'_mean']=mean(vals) if vals else None
            row[k+'_sd']=stdev(vals) if len(vals)>1 else (0 if vals else None)
        result.append(row)
    return result


def control():
    # Две совместимые GPU; большой запас позволяет увидеть ошибочный повтор.
    return [Job(1,0,8,5,45),Job(2,25,8,4,50)], [NodeSpec(1,8),NodeSpec(2,8)]


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--scenario',choices=SCENARIOS); p.add_argument('--mode',choices=('central','cnp'),default='cnp')
    p.add_argument('--protected',action='store_true'); p.add_argument('--out',default='results_lr4')
    p.add_argument('--load',choices=(*LOADS,'control'),default='heterogeneous'); p.add_argument('--delay',type=int,choices=(0,1),default=1)
    p.add_argument('--seed',type=int,default=0); p.add_argument('--repetitions',type=int,default=30)
    args=p.parse_args(); out=Path(args.out); out.mkdir(exist_ok=True,parents=True)
    rows=[]; controls=[]
    def execute(load,scenario,mode,delay,protected,seed,dest):
        jobs,specs=control() if load=='control' else generate_conflict(load,seed)
        metrics,trace=run(jobs,specs,mode,scenario,protected,delay)
        row=dict(load=load,scenario=scenario,mode=mode,delay=delay,protected=int(protected),seed=seed,**metrics)
        dest.append(row)
        if seed==0 or args.scenario:
            tag=f'{load}_{scenario}_{mode}_{delay}_{int(protected)}_{seed}'
            (out/f'{tag}.json').write_text(json.dumps(trace,ensure_ascii=False,indent=2),encoding='utf-8')
    if args.scenario:
        execute(args.load,args.scenario,args.mode,args.delay,args.protected,args.seed,rows)
        print(json.dumps(rows[0],ensure_ascii=False,indent=2))
    else:
        if args.repetitions<1: p.error('repetitions must be positive')
        for load in LOADS:
            for scenario in SCENARIOS:
                for mode in ('central','cnp'):
                    for delay in (0,1):
                        for protected in (False,True):
                            for seed in range(args.repetitions): execute(load,scenario,mode,delay,protected,seed,rows)
        for scenario in SCENARIOS:
            for mode in ('central','cnp'):
                for delay in (0,1):
                    for protected in (False,True): execute('control',scenario,mode,delay,protected,0,controls)
        write_csv(out/'controls.csv',controls)
    write_csv(out/'runs.csv',rows); write_csv(out/'summary.csv',summarize(rows))
    print(f'Runs: {len(rows)}, controls: {len(controls)}. Output: {out}')

if __name__=='__main__': main()
