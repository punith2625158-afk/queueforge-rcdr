"""Paired 3-worker discrete-event simulation; no production throughput claim."""
import json,heapq
from pathlib import Path
from statistics import mean
from queueforge.multiworker import choose_multi,verify_certificate
from queueforge.scheduler import choose,edf_key,MAX_READY_WAIT
from scripts.benchmark_rcdr import workload

def simulate(jobs,policy,workers=3):
    pending=list(jobs);ready=[];actual=[0.]*workers;pred=[0.]*workers;now=0.;ontime=weighted=changed=certs=0;wait=[]
    while pending or ready:
        if not ready:now=max(now,pending[0]['available_at'])
        now=max(now,min(actual));slot=min(range(workers),key=lambda i:(actual[i],i))
        while pending and pending[0]['available_at']<=now:ready.append(pending.pop(0))
        if not ready:continue
        aged=[j for j in ready if now-j['available_at']>=MAX_READY_WAIT]
        if aged:j=min(aged,key=lambda x:(x['available_at'],x['id']))
        elif policy=='edf':j=min(ready,key=edf_key)
        elif policy=='spt':j=min(ready,key=lambda x:(x['estimate_seconds'],x['available_at'],x['id']))
        elif policy=='single':j,_=choose(ready,now)
        else:
            free=[now if a<=now else max(now,p) for a,p in zip(actual,pred)]
            j,c=choose_multi(ready,now,free);assert verify_certificate(c);certs+=1;changed+=j['id']!=c['baseline_order'][0]
        ready.remove(j);actual[slot]=now+j['actual'];pred[slot]=now+j['estimate_seconds'];wait.append(now-j['available_at'])
        if actual[slot]<=j['deadline_at']:ontime+=1;weighted+=1+j['priority']
    return dict(on_time=ontime,weighted=weighted,changed=changed,certificates=certs,mean_wait=mean(wait))

def run():
    records=[]
    for profile in ('tight','loose','noisy'):
        for seed in range(500,530):
            jobs=workload(seed,profile,100)
            # Increase load for three workers without changing estimated run durations.
            for j in jobs:
                shift=j['available_at']*.75;j['available_at']-=shift;j['deadline_at']-=shift
            for p in ('edf','spt','single','multi'):records.append(dict(profile=profile,seed=seed,policy=p,**simulate(jobs,p)))
    summary={p:{m:{'on_time_pct':sum(r['on_time'] for r in records if r['profile']==p and r['policy']==m)/30,'weighted':sum(r['weighted'] for r in records if r['profile']==p and r['policy']==m),'certificates':sum(r['certificates'] for r in records if r['profile']==p and r['policy']==m),'changed':sum(r['changed'] for r in records if r['profile']==p and r['policy']==m)} for m in ('edf','spt','single','multi')} for p in ('tight','loose','noisy')}
    return dict(workers=3,seeds_per_profile=30,jobs_per_seed=100,summary=summary,records=records)
if __name__=='__main__':
    r=run();Path('multiworker-benchmark.json').write_text(json.dumps(r,indent=2));print(json.dumps(r['summary'],indent=2))
