"""Построение графиков по runs.csv; требуется matplotlib."""
import argparse
import csv
from pathlib import Path
from statistics import mean, stdev
from lab4 import SCENARIOS

LABELS = {'normal':'Контроль','silence':'Молчание','false_ack':'Ложный ACK',
          'wrong_duration':'Подмена','forged_finish':'Ложный FINISH','lost_ack':'Потеря ACK',
          'disconnect':'Разрыв связи','lost_finish':'Потеря FINISH','start_failure':'Сбой запуска'}


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--out',default='results_lr4'); args=p.parse_args()
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    out=Path(args.out)
    with (out/'runs.csv').open(encoding='utf-8-sig',newline='') as f: rows=list(csv.DictReader(f))
    scenarios=[s for s in SCENARIOS if any(r['scenario']==s for r in rows)]
    x=list(range(len(scenarios))); width=.36
    for metric,filename,ylabel,scale in [('rate','completion.png','Корректно завершено, %',100),
                                        ('duplicate_starts','duplicates.png','Повторные запуски на прогон',1),
                                        ('coordination_cost','cost.png','Стоимость координации, усл. ед.',1)]:
        fig,ax=plt.subplots(figsize=(10.5,4.0))
        for pr,color,label,offset in [('0','#687e92','Без защиты',-width/2),('1','#287b79','С защитой',width/2)]:
            selected=[[scale*float(r[metric]) for r in rows if r['scenario']==s and r['protected']==pr] for s in scenarios]
            if not any(selected): continue
            vals=[mean(v) if v else 0 for v in selected]
            # SD для доли выполнения (не доверительный интервал), остальные — среднее.
            err=[stdev(v) if len(v)>1 else 0 for v in selected] if metric=='rate' else None
            ax.bar([i+offset for i in x],vals,width,color=color,label=label,yerr=err,capsize=2)
        ax.set_xticks(x,[LABELS[s] for s in scenarios],rotation=24,ha='right')
        ax.set_ylabel(ylabel); ax.legend(frameon=False,loc='upper right'); ax.grid(axis='y',alpha=.25); ax.set_axisbelow(True)
        ax.spines[['top','right']].set_visible(False); ax.set_ylim(bottom=0, top=100 if metric=='rate' else None)
        fig.tight_layout(); fig.savefig(out/filename,dpi=180); plt.close(fig)

if __name__=='__main__': main()
