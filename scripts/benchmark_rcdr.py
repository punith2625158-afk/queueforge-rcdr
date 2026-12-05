"""Reproducible single-slot simulation; no real-time sleep, no throughput claim."""
import json
import random
from statistics import mean
from queueforge.scheduler import choose, edf_key, MAX_READY_WAIT

POLICIES = ('priority','edf','spt','nominal_only','rcdr')


def workload(seed, profile, n=80):
    r = random.Random(seed)
    jobs=[]; arrival=0.
    for i in range(n):
        arrival += r.expovariate(1/(2.2 if profile=='tight' else 5.5))
        estimate=r.uniform(.5,7)
        factor=r.uniform(.8,1.25) if profile!='noisy' else r.uniform(.45,1.8)
        if r.random()<.12: factor*=1.5
        slack=r.uniform(1,13) if profile=='tight' else r.uniform(6,35)
        jobs.append(dict(id=str(i),available_at=arrival,deadline_at=arrival+estimate+slack,
                         estimate_seconds=estimate,actual=estimate*factor,priority=r.randrange(0,5)))
    return jobs


def simulate(jobs, policy):
    pending=list(jobs); ready=[]; t=0.; count=0; value=0; wait=[]; changed=0
    while pending or ready:
        if not ready: t=max(t,pending[0]['available_at'])
        while pending and pending[0]['available_at']<=t: ready.append(pending.pop(0))
        # Same aging safeguard for all policies; isolate dispatch logic.
        aged=[j for j in ready if t-j['available_at']>=MAX_READY_WAIT]
        if aged: j=min(aged,key=lambda x:(x['available_at'],x['id']))
        elif policy=='edf': j=min(ready,key=edf_key)
        elif policy=='priority': j=min(ready,key=lambda x:(-x['priority'],x['available_at'],x['id']))
        elif policy=='spt': j=min(ready,key=lambda x:(x['estimate_seconds'],x['available_at'],x['id']))
        else:
            j,detail=choose(ready,t,robust=policy=='rcdr'); changed+=detail['changed']
        ready.remove(j); wait.append(t-j['available_at']); t+=j['actual']
        if t<=j['deadline_at']: count+=1; value+=1+j['priority']
    return {'on_time':count,'weighted_on_time':value,'mean_wait_seconds':mean(wait),'changed':changed}


def main():
    results={}
    for profile in ('tight','loose','noisy'):
        all_runs={p:[] for p in POLICIES}
        for seed in range(50):
            jobs=workload(seed,profile)
            for p in POLICIES: all_runs[p].append(simulate(jobs,p))
        results[profile]={p:{'on_time_pct':round(sum(x['on_time'] for x in runs)/40,2),
                              'weighted_on_time':sum(x['weighted_on_time'] for x in runs),
                              'mean_wait_seconds':round(mean(x['mean_wait_seconds'] for x in runs),2),
                              'changed':sum(x['changed'] for x in runs),
                              'wins_vs_edf':sum(a['weighted_on_time']>b['weighted_on_time'] for a,b in zip(runs,all_runs['edf'])),
                              'losses_vs_edf':sum(a['weighted_on_time']<b['weighted_on_time'] for a,b in zip(runs,all_runs['edf']))} for p,runs in all_runs.items()}
    print(json.dumps({'seeds_per_profile':50,'jobs_per_seed':80,'profiles':results},indent=2))

if __name__=='__main__': main()
