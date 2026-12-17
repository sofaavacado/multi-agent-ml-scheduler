"""Воспроизводимые парные эксперименты и демонстрация (Python 3.10+)."""
import argparse
import csv
import json
import random
from pathlib import Path
from statistics import mean, stdev
from mas import Job, NodeSpec, simulate

SCENARIOS = {
    'light': (20, [8,12,16,24], 100, (15,45)),
    'dense': (50, [8,12,16,24], 45, (5,25)),
    'scaled': (50, [8,12,16,24,8,12,16,24], 45, (5,25)),
    'tight': (30, [8,12,16,24], 70, (0,8)),
}


def generate(scenario, seed):
    count, memory, arrival, slack = SCENARIOS[scenario]
    rng = random.Random(seed)
    jobs = []
    for i in range(1,count+1):
        r = rng.randint(0,arrival)
        m = rng.choice([4,8,12,16,24])
        p = rng.randint(5,20)
        jobs.append(Job(i,r,m,p,r+p+rng.randint(*slack)))
    return jobs, [NodeSpec(i+1,m) for i,m in enumerate(memory)]


def write_csv(path, rows):
    if not rows: return
    with path.open('w',encoding='utf-8-sig',newline='') as f:
        writer = csv.DictWriter(f,fieldnames=list(rows[0]))
        writer.writeheader(); writer.writerows(rows)


def batch(out, repetitions=30):
    out.mkdir(parents=True,exist_ok=True)
    rows = []
    for scenario in SCENARIOS:
        for seed in range(repetitions):
            jobs,nodes = generate(scenario,seed)
            for delay in (0,1):
                reference = None
                for mode in ('central','cnp'):
                    metrics, records, log = simulate(jobs,nodes,mode,delay)
                    if reference is None: reference = records
                    else: assert records == reference
                    rows.append(dict(scenario=scenario,seed=seed,delay=delay,mode=mode,**metrics))
                    if seed==0:
                        tag=f'{scenario}_{mode}_{delay}'
                        write_csv(out/f'{tag}_jobs.csv',[dict(id=j.id,r=j.r,m=j.m,p=j.p,d=j.d,**records[j.id]) for j in jobs])
                        write_csv(out/f'{tag}_messages.csv',[dict(m,payload=json.dumps(m['payload'],ensure_ascii=False)) for m in log])
    write_csv(out/'runs.csv',rows)
    summary=[]
    for scenario in SCENARIOS:
        for delay in (0,1):
            for mode in ('central','cnp'):
                group=[r for r in rows if (r['scenario'],r['delay'],r['mode'])==(scenario,delay,mode)]
                row=dict(scenario=scenario,delay=delay,mode=mode,runs=len(group))
                for key in ('completion_rate','avg_wait','makespan','messages','coordination_messages','coordination_bytes','coordination_cost'):
                    x=[r[key] for r in group if r[key] is not None]
                    row[key+'_mean']=mean(x) if x else None
                    row[key+'_sd']=stdev(x) if len(x)>1 else (0 if x else None)
                summary.append(row)
    write_csv(out/'summary.csv',summary)
    # Парная проверка: при одинаковых календарях и критериях назначения совпадают.
    for scenario in SCENARIOS:
        for seed in range(repetitions):
            for delay in (0,1):
                a,b=[r for r in rows if (r['scenario'],r['seed'],r['delay'])==(scenario,seed,delay)]
                assert all(a[k]==b[k] for k in ('completed','avg_wait','makespan'))
    return summary


def demo(args):
    if args.input:
        config=json.loads(args.input.read_text(encoding='utf-8'))
        jobs=[Job(**j) for j in config['jobs']]
        nodes=[NodeSpec(**n) for n in config['nodes']]
    else:
        jobs,nodes=generate(args.scenario,args.seed)
    for mode in ('central','cnp') if args.mode=='both' else (args.mode,):
        metrics,records,log=simulate(jobs,nodes,mode,args.delay)
        print('\n', mode, 'delay=',args.delay)
        print(json.dumps(metrics,ensure_ascii=False,indent=2))
        print('ID   r  m  p  d | статус       узел  старт  конец')
        for j in sorted(jobs,key=lambda j:(j.r,j.id)):
            rec=records[j.id]
            print(f'{j.id:2} {j.r:3} {j.m:2} {j.p:2} {j.d:3} | {rec["status"]:12} {str(rec["node"]):5} {str(rec["start"]):5} {rec["end"]}')
        if args.trace:
            for m in log:
                print(f'{m["sent"]:3}->{m["delivered"]:3} {m["sender"]:3}->{m["receiver"]:3} {m["kind"]:17} J{m["job"]} A{m["attempt"]} {m["payload"]}')


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--batch',action='store_true')
    p.add_argument('--out',type=Path,default=Path(__file__).parent/'results')
    p.add_argument('--repetitions',type=int,default=30)
    p.add_argument('--scenario',choices=SCENARIOS,default='light')
    p.add_argument('--seed',type=int,default=0)
    p.add_argument('--mode',choices=['central','cnp','both'],default='both')
    p.add_argument('--delay',type=int,choices=[0,1],default=0)
    p.add_argument('--trace',action='store_true')
    p.add_argument('--input',type=Path,help='JSON с заявками и узлами для демонстрации')
    args=p.parse_args()
    if args.batch:
        if args.repetitions<1: p.error('repetitions >= 1')
        print('Групп результатов:',len(batch(args.out,args.repetitions)))
    else: demo(args)
