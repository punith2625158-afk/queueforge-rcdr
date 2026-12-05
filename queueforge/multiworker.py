"""Finite-scenario, multi-worker dispatch certificate (experimental simulator)."""
import heapq
import math
from .scheduler import edf_key,HORIZON

def _forecast(order,free,now,factor,shock):
    slots=list(free);heapq.heapify(slots); good=[]
    for j in order:
        t=heapq.heappop(slots)+j['estimate_seconds']*(1.5 if shock==j['id'] else factor)
        heapq.heappush(slots,t)
        if t<=j['deadline_at']+1e-9:good.append(j['id'])
    return sorted(good)

def choose_multi(jobs,now,free):
    """Ready jobs only, fixed worker availability estimates. Guard high-priority jobs individually."""
    base=sorted(jobs,key=edf_key)[:HORIZON];free=sorted(free)
    if not base or not free or not math.isfinite(now) or any(not math.isfinite(x) or x<now for x in free) or free[0]!=now:raise ValueError('need ready jobs and at least one free worker')
    ids=[j['id'] for j in base];weights={j['id']:1+j['priority'] for j in base};protected={j['id'] for j in base if j['priority']>=3}
    if len(set(ids))!=len(ids) or any(not math.isfinite(j['estimate_seconds']) or j['estimate_seconds']<=0 or not math.isfinite(j['deadline_at']) or j['available_at']>now or j['priority']<0 for j in base):raise ValueError('invalid ready jobs')
    scenarios=[('nominal',1.,None),('fast',.8,None),('slow',1.25,None)]+[('shock:'+i,1.,i) for i in ids]
    def forecasts(order):return [_forecast(order,free,now,f,s) for _,f,s in scenarios]
    def value(good):return sum(weights[i] for i in good)
    before=forecasts(base);best=base;after=before;rank=(0,0)
    for j in base[1:]:
        order=[j]+[x for x in base if x['id']!=j['id']];out=forecasts(order);gains=[value(a)-value(b) for a,b in zip(out,before)]
        if min(gains)>=0 and all((set(b)&protected)<=set(a) for a,b in zip(out,before)) and (sum(gains),min(gains))>rank:
            best,after,rank=order,out,(sum(gains),min(gains))
    return best[0],{'version':'multi-rcdr-1','now':now,'worker_free':free,'snapshot':[{k:j[k] for k in ('id','deadline_at','estimate_seconds','priority','available_at')} for j in base],'baseline_order':ids,'selected_order':[j['id'] for j in best],'scenarios':[{'name':s[0],'baseline_on_time':b,'selected_on_time':a,'gain':value(a)-value(b)} for s,b,a in zip(scenarios,before,after)]}

def verify_certificate(c):
    """Recompute full deterministic decision; reject changed inputs/outputs that do not replay."""
    try:return choose_multi(c['snapshot'],c['now'],c['worker_free'])[1]==c
    except (KeyError,TypeError,ValueError,IndexError,OverflowError):return False
