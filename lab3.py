"""ЛР3: сравнение FIFO и арбитража по остаточному запасу времени."""
import argparse
import json
import random
from pathlib import Path
from statistics import mean, stdev
from mas import Job, NodeSpec, simulate
from experiments import write_csv

SCENARIOS = ('single', 'heterogeneous', 'staggered')
POLICIES = ('fifo', 'slack')
MODES = ('central', 'cnp')
URGENT_LIMIT = 8


def generate_conflict(scenario, seed):
    rng = random.Random(seed)
    if scenario == 'control':
        return [Job(1,0,8,10,20), Job(2,0,8,10,10)], [NodeSpec(1,8)]
    if scenario == 'control_delay':
        return [Job(1,0,8,10,24), Job(2,0,8,10,14)], [NodeSpec(1,8)]
    if scenario not in SCENARIOS:
        raise ValueError(scenario)
    memory = [8] if scenario == 'single' else [8,12,24]
    jobs = []
    for i in range(1,31):
        # Ровно 15 заявок каждого класса; порядок ID не связан с классом.
        urgent = i <= 15
        r = 0 if scenario == 'single' else (rng.choice([0,5,10,15]) if scenario == 'heterogeneous' else rng.randint(0,100))
        m = 8 if scenario == 'single' else rng.choice([8,12,24])
        p = rng.randint(3,12)
        q = rng.randint(4,8) if urgent else rng.randint(15,35)
        jobs.append((r,m,p,r+p+q))
    rng.shuffle(jobs)
    return [Job(i,*params) for i,params in enumerate(jobs,1)], [NodeSpec(i,m) for i,m in enumerate(memory,1)]


def group(job):
    return 'urgent' if job.d-job.r-job.p <= URGENT_LIMIT else 'flexible'


def evaluate(jobs, nodes, mode, delay, policy):
    audit = []
    base, records, messages = simulate(jobs,nodes,mode,delay,policy,audit)
    extra = {}
    for name in ('urgent','flexible'):
        members = [j for j in jobs if group(j)==name]
        done = [j for j in members if records[j.id]['status']=='finished']
        waits = [records[j.id]['start']-j.r for j in done]
        extra.update({name+'_total':len(members), name+'_completed':len(done),
                      name+'_rate':len(done)/len(members) if members else None,
                      name+'_wait':mean(waits) if waits else None})
    rates = [extra[name+'_rate'] for name in ('urgent','flexible')]
    extra['jain'] = (sum(rates)**2/(2*sum(x*x for x in rates))
                     if all(x is not None for x in rates) and any(rates) else None)
    # Проверки на фактических подтверждённых бронях и конечных статусах.
    intervals = {f'U{n.id}':list(n.occupied) for n in nodes}
    for j in jobs:
        rec=records[j.id]
        if rec['status']=='finished':
            intervals[rec['node']].append((rec['start'],rec['end']))
    overlaps = sum(a[0]<b[1] and b[0]<a[1] for spans in intervals.values()
                   for i,a in enumerate(spans) for b in spans[i+1:])
    starts = [m['job'] for m in messages if m['kind']=='START']
    finishes = [m['job'] for m in messages if m['kind']=='FINISH']
    extra.update(overlaps=overlaps, duplicate_starts=len(starts)-len(set(starts)),
                 late_finishes=sum(records[j.id]['end']>j.d for j in jobs if records[j.id]['status']=='finished'),
                 contention_decisions=len(audit), changed_choices=sum(a['selected']!=a['fifo_choice'] for a in audit))
    assert overlaps==0 and extra['duplicate_starts']==0 and extra['late_finishes']==0
    assert sorted(starts)==sorted(finishes)==sorted(j.id for j in jobs if records[j.id]['status']=='finished')
    return {**base,**extra},records,messages,audit


def export_trace(out, tag, jobs, records, messages, audit):
    write_csv(out/f'{tag}_jobs.csv',[dict(id=j.id,r=j.r,m=j.m,p=j.p,d=j.d,group=group(j),**records[j.id]) for j in jobs])
    write_csv(out/f'{tag}_messages.csv',[dict(m,payload=json.dumps(m['payload'],ensure_ascii=False)) for m in messages])
    (out/f'{tag}_arbitration.json').write_text(json.dumps(audit,ensure_ascii=False,indent=2),encoding='utf-8')


def batch(out, repetitions=30):
    out.mkdir(parents=True,exist_ok=True)
    rows=[]; controls=[]
    for scenario in ('control','control_delay'):
        jobs,nodes=generate_conflict(scenario,0)
        for delay in (0,1):
            for mode in MODES:
                for policy in POLICIES:
                    metrics,records,messages,audit=evaluate(jobs,nodes,mode,delay,policy)
                    tag=f'{scenario}_{mode}_{delay}_{policy}'
                    controls.append(dict(scenario=scenario,delay=delay,mode=mode,policy=policy,**metrics))
                    export_trace(out,tag,jobs,records,messages,audit)
    for scenario in SCENARIOS:
        for seed in range(repetitions):
            jobs,nodes=generate_conflict(scenario,seed)
            for delay in (0,1):
                for policy in POLICIES:
                    reference=None
                    for mode in MODES:
                        metrics,records,messages,audit=evaluate(jobs,nodes,mode,delay,policy)
                        if reference is None: reference=records
                        else: assert records==reference
                        rows.append(dict(scenario=scenario,seed=seed,delay=delay,mode=mode,policy=policy,**metrics))
                        if seed==0: export_trace(out,f'{scenario}_{mode}_{delay}_{policy}',jobs,records,messages,audit)
    write_csv(out/'controls.csv',controls); write_csv(out/'runs.csv',rows)
    summary=[]
    for scenario in SCENARIOS:
        for delay in (0,1):
            for mode in MODES:
                for policy in POLICIES:
                    subset=[r for r in rows if (r['scenario'],r['delay'],r['mode'],r['policy'])==(scenario,delay,mode,policy)]
                    row=dict(scenario=scenario,delay=delay,mode=mode,policy=policy,runs=len(subset))
                    for k in ('completion_rate','urgent_rate','flexible_rate','avg_wait','urgent_wait','flexible_wait','jain','messages','coordination_cost','makespan','contention_decisions','changed_choices','overlaps','duplicate_starts','late_finishes'):
                        vals=[r[k] for r in subset if r[k] is not None]
                        row[k+'_mean']=mean(vals) if vals else None
                        row[k+'_sd']=stdev(vals) if len(vals)>1 else (0 if vals else None)
                        row[k+'_n']=len(vals)
                    summary.append(row)
    write_csv(out/'summary.csv',summary)
    paired=[]
    for scenario in SCENARIOS:
        for delay in (0,1):
            for mode in MODES:
                group_rows=[r for r in rows if (r['scenario'],r['delay'],r['mode'])==(scenario,delay,mode)]
                pairs=[{r['policy']:r for r in group_rows if r['seed']==s} for s in range(repetitions)]
                deltas=[p['slack']['completion_rate']-p['fifo']['completion_rate'] for p in pairs]
                paired.append(dict(scenario=scenario,delay=delay,mode=mode,delta_mean=mean(deltas),delta_sd=stdev(deltas) if len(deltas)>1 else 0,
                                   improved=sum(x>1e-10 for x in deltas),equal=sum(abs(x)<=1e-10 for x in deltas),worse=sum(x<-1e-10 for x in deltas)))
    write_csv(out/'paired.csv',paired)
    return len(rows),len(controls)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--scenario',choices=('control','control_delay',*SCENARIOS),default='control')
    p.add_argument('--mode',choices=(*MODES,'both'),default='both')
    p.add_argument('--policy',choices=(*POLICIES,'both'),default='both')
    p.add_argument('--delay',type=int,choices=(0,1),default=0)
    p.add_argument('--seed',type=int,default=0)
    p.add_argument('--batch',action='store_true'); p.add_argument('--repetitions',type=int,default=30)
    p.add_argument('--out',type=Path,default=Path(__file__).parent/'results_lr3')
    p.add_argument('--trace',action='store_true')
    args=p.parse_args()
    if args.repetitions<1: p.error('repetitions >= 1')
    if args.batch:
        print('Основные и контрольные прогоны:',batch(args.out,args.repetitions)); return
    jobs,nodes=generate_conflict(args.scenario,args.seed)
    for mode in MODES if args.mode=='both' else (args.mode,):
        for policy in POLICIES if args.policy=='both' else (args.policy,):
            metrics,records,messages,audit=evaluate(jobs,nodes,mode,args.delay,policy)
            print(f'\n{mode} / {policy} / L={args.delay}')
            print(json.dumps(metrics,ensure_ascii=False,indent=2))
            for j in jobs: print(f'J{j.id}: {group(j)} r={j.r} m={j.m} p={j.p} d={j.d} -> {records[j.id]}')
            if args.trace:
                print('Решения арбитража:'); print(json.dumps(audit,ensure_ascii=False,indent=2))
                print('Сообщения:'); print('\n'.join(str(m) for m in messages))

if __name__=='__main__': main()
