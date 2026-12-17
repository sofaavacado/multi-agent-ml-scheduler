"""Графики по результатам пакетных экспериментов."""
import csv
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

ROOT=Path(__file__).parent/'results'
rows=list(csv.DictReader((ROOT/'summary.csv').open(encoding='utf-8-sig')))
names=['light','dense','scaled','tight']
labels=['20 / 4','50 / 4','50 / 8','30 / 4\nжёсткие сроки']

def get(s,d,m,k):
    return float(next(r[k] for r in rows if (r['scenario'],r['delay'],r['mode'])==(s,str(d),m)))

def plot(key, title, ylabel, file, factor=1, equal=False):
    fig,ax=plt.subplots(figsize=(8,4.1),layout='constrained')
    pairs=[(0,'central'),(1,'central')] if equal else [(0,'central'),(0,'cnp'),(1,'central'),(1,'cnp')]
    width=.72/len(pairs)
    for i,(d,m) in enumerate(pairs):
        x=[j+(i-(len(pairs)-1)/2)*width for j in range(4)]
        vals=[factor*get(s,d,m,key+'_mean') for s in names]
        err=[factor*get(s,d,m,key+'_sd') for s in names]
        label=f'Задержка {d} мин' if equal else f'{"ЦД" if m=="central" else "CNP"}, {d} мин'
        ax.bar(x,vals,width*.94,yerr=err,capsize=2,label=label)
    ax.set_xticks(range(4),labels); ax.set_xlabel('Число заявок / узлов'); ax.set_ylabel(ylabel); ax.set_title(title)
    ax.legend(fontsize=9); ax.grid(axis='y',alpha=.25); ax.set_axisbelow(True)
    fig.savefig(ROOT/file,dpi=180); plt.close(fig)

plot('completion_rate','Доля заявок, завершённых к дедлайну','Доля, %','completion.png',100,True)
plot('avg_wait','Ожидание запуска среди выполненных заявок','Минуты','waiting.png',equal=True)
plot('messages','Число сообщений за прогон','Сообщения','messages.png')
plot('coordination_cost','Условная стоимость координации','Условные единицы','cost.png')

rows=list(csv.DictReader((ROOT/'light_central_1_jobs.csv').open(encoding='utf-8-sig')))
fig,ax=plt.subplots(figsize=(8,3.2),layout='constrained')
for r in rows:
    if r['status']=='finished':
        y=int(r['node'][1:]); s=int(r['start']); e=int(r['end'])
        ax.barh(y,e-s,left=s,height=.65,edgecolor='white')
        ax.text((s+e)/2,y,'J'+r['id'],ha='center',va='center',fontsize=7)
ax.set_yticks(range(1,5),[f'U{i}' for i in range(1,5)]); ax.set_xlabel('Модельная минута'); ax.set_title('Календарь запусков: light, seed=0, задержка 1 мин')
ax.grid(axis='x',alpha=.25); ax.set_axisbelow(True)
fig.savefig(ROOT/'gantt_example.png',dpi=180); plt.close(fig)
