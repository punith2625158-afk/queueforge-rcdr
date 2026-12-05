import concurrent.futures
import pytest
from fastapi.testclient import TestClient
from queueforge.api import create_app
from queueforge.store import Store, Conflict
from queueforge.worker import run_job

@pytest.fixture
def store(tmp_path): return Store(tmp_path/'test.db')

def add(s,**kw): return s.submit('demo',{'seconds':0},**kw)[0]

def test_priority_and_finish(store):
    low=add(store,priority=1,now=1); high=add(store,priority=9,now=2)
    j=store.claim('w',now=3); assert j['id']==high['id']; assert j['attempts']==1
    assert store.finish(j['id'],j['lease_token'],result={'ok':True},now=4)
    assert store.get(j['id'])['result']=={'ok':True}
    assert store.claim('w',now=4)['id']==low['id']

def test_idempotency(store):
    a,created=store.submit('demo',{},idem_key='one'); b,again=store.submit('demo',{},idem_key='one')
    assert created and not again and a['id']==b['id']
    with pytest.raises(Conflict): store.submit('demo',{'seconds':1},idem_key='one')

def test_concurrent_claims(store):
    ids={add(store)['id'] for _ in range(40)}
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        jobs=list(pool.map(lambda i:store.claim(f'w{i}'),range(50)))
    claimed=[j['id'] for j in jobs if j]; assert len(claimed)==len(set(claimed))==40 and set(claimed)==ids

def test_concurrent_idempotency(store):
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results=list(pool.map(lambda _:store.submit('demo',{},idem_key='same'),range(20)))
    assert len({j['id'] for j,_ in results})==1
    assert sum(created for _,created in results)==1

def test_retry_dead_replay(store):
    j=add(store,max_attempts=2,now=0); a=store.claim('w',now=0)
    assert store.finish(j['id'],a['lease_token'],error='fail',now=0)
    assert store.claim('w',now=.9) is None
    b=store.claim('w',now=1); assert b['attempts']==2
    store.finish(j['id'],b['lease_token'],error='fail again',now=1)
    assert store.get(j['id'])['state']=='dead'
    assert store.replay(j['id'],now=2)['attempts']==0
    assert store.claim('w',now=2)['attempts']==1

def test_lease_recovery_and_fencing(store):
    j=add(store,now=0); a=store.claim('old',lease_seconds=2,now=0)
    assert not store.finish(j['id'],a['lease_token'],result={},now=2)
    assert store.claim('new',now=2) is None
    b=store.claim('new',now=3); assert b['id']==j['id'] and b['attempts']==2
    assert not store.finish(j['id'],a['lease_token'],result={},now=4)
    assert store.finish(j['id'],b['lease_token'],result={'new':True},now=4)

def test_heartbeat_and_cancel(store):
    j=add(store,now=0); a=store.claim('w',lease_seconds=2,now=0)
    assert store.heartbeat(j['id'],a['lease_token'],lease_seconds=4,now=1)
    assert store.claim('other',now=3) is None
    store.cancel(j['id'],now=3)
    assert not store.finish(j['id'],a['lease_token'],result={},now=4)
    assert not store.heartbeat(j['id'],a['lease_token'],now=4)
    assert store.get(j['id'])['state']=='cancelled'

def test_persistence_and_events(store):
    j=add(store); other=Store(store.path); a=other.claim('w'); run_job(other,a)
    assert store.get(j['id'])['state']=='succeeded'
    assert [e['event'] for e in store.history(j['id'])]==['submitted','claimed','succeeded']

def test_api(tmp_path):
    with TestClient(create_app(tmp_path/'api.db')) as c:
        assert c.get('/').status_code==200 and c.get('/health').json()=={'status':'ok'}
        body={'kind':'sha256','payload':{'text':'abc'}}; headers={'Idempotency-Key':'x'}
        r=c.post('/api/jobs',json=body,headers=headers); assert r.status_code==201
        job=r.json(); assert 'lease_token' not in job
        assert c.post('/api/jobs',json=body,headers=headers).status_code==200
        assert c.post('/api/jobs',json={**body,'priority':1},headers=headers).status_code==409
        assert c.post('/api/jobs',json={'kind':'demo','payload':{'seconds':100}}).status_code==422
        store=c.app.state.store; run_job(store,store.claim('w'))
        assert c.get('/api/jobs/'+job['id']).json()['result']['sha256'].startswith('ba7816bf')
        assert c.post('/api/jobs/'+job['id']+'/cancel').status_code==409
        assert c.get('/api/metrics').json()['states']['succeeded']==1
        assert c.get('/api/jobs?state=succeeded').json()['items'][0]['id']==job['id']
        assert c.get('/api/jobs/missing').status_code==404

def test_cursor(tmp_path):
    with TestClient(create_app(tmp_path/'api.db')) as c:
        for _ in range(5): add(c.app.state.store,now=10)
        seen=[]; cursor={}
        while cursor is not None:
            data=c.get('/api/jobs',params={'limit':2,**cursor}).json(); seen.extend(j['id'] for j in data['items']); cursor=data['next_cursor']
        assert len(seen)==len(set(seen))==5

def test_dead_on_expiry(store):
    j=add(store,max_attempts=1,now=0); store.claim('lost',lease_seconds=1,now=0)
    assert store.claim('new',now=1) is None
    assert store.get(j['id'])['state']=='dead'
