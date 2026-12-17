"""Графики по сохранённой сводке ЛР3."""
import csv
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt


def main():
    out=Path(__file__).parent/'results_lr3'
    with (out/'summary.csv').open(encoding='utf-8-sig') as f:
        data={(r['scenario'],int(r['delay']),r['policy']):r for r in csv.DictReader(f) if r['mode']=='central'}
    labels=['1 GPU\nL=0','1 GPU\nL=1','3 GPU, пачки\nL=0','3 GPU, пачки\nL=1','3 GPU, поток\nL=0','3 GPU, поток\nL=1']
    pairs=[(s,d) for s in ('single','heterogeneous','staggered') for d in (0,1)]
    plt.rcParams.update({'font.size':10,'font.family':'DejaVu Sans'})
    def plot(metric,name,ylabel,scale=100):
        fig,ax=plt.subplots(figsize=(8,3.8))
        for p,shift,color,label in [('fifo',-.19,'#667b91','FIFO'),('slack',.19,'#287e78','По запасу времени')]:
            v=[float(data[s,d,p][metric+'_mean'])*scale for s,d in pairs]
            sd=[float(data[s,d,p][metric+'_sd'])*scale for s,d in pairs]
            ax.bar([i+shift for i in range(6)],v,.36,yerr=sd,capsize=2,color=color,label=label)
        ax.set_xticks(range(6),labels); ax.set_ylabel(ylabel); ax.set_ylim(bottom=0); ax.grid(axis='y',alpha=.2); ax.set_axisbelow(True); ax.legend(loc='upper left',frameon=False,ncol=2)
        fig.tight_layout(); fig.savefig(out/name,dpi=180); plt.close(fig)
    plot('completion_rate','completion.png','Выполнено в срок, %')
    plot('urgent_rate','urgent.png','Срочные заявки выполнены, %')
    plot('flexible_rate','flexible.png','Несрочные заявки выполнены, %')

if __name__=='__main__': main()
