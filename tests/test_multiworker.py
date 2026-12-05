from copy import deepcopy
from queueforge.multiworker import choose_multi,verify_certificate
from scripts.benchmark_multi import simulate
from scripts.benchmark_rcdr import workload

def test_guard_and_replay():
    jobs=[dict(id=str(i),available_at=0,deadline_at=d,estimate_seconds=p,priority=w) for i,(d,p,w) in enumerate([(3,10,0),(4,2,3),(5,2,1),(7,3,0)])]
    _,c=choose_multi(jobs,0,[0,2]);assert verify_certificate(c)
    for row in c['scenarios']:
        assert row['gain']>=0
        assert ('1' not in row['baseline_on_time']) or ('1' in row['selected_on_time'])
    bad=deepcopy(c);bad['scenarios'][0]['gain']+=1;assert not verify_certificate(bad)

def test_paired_multi():
    jobs=workload(44,'noisy',30);result=simulate(jobs,'multi');assert 0<=result['on_time']<=30;assert result['certificates']>0
