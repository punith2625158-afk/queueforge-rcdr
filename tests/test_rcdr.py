import json
import random
import sqlite3
import pytest
from fastapi.testclient import TestClient
from queueforge.api import create_app
from queueforge.scheduler import choose
from queueforge.store import Store, Conflict


def job(id, duration, deadline, priority=0):
    return dict(id=id,estimate_seconds=duration,deadline_at=deadline,priority=priority,available_at=0)


def test_rescue_and_audit():
    jobs=[job('long',12,5),job('short1',2,8),job('short2',2,10)]
    j,d=choose(jobs,0)
    assert j['id']=='short1' and d['changed']
    assert d['nominal_rescued']==['short1']
    assert all(s['selected_value']>=s['baseline_value'] for s in d['scenarios'])


def test_guard_and_determinism():
    r=random.Random(8)
    for _ in range(50):
        jobs=[job(str(i),r.uniform(1,8),r.uniform(2,30),r.randrange(5)) for i in range(8)]
        j,d=choose(jobs,0)
        assert choose(list(reversed(jobs)),0)==(j,d)
        assert all(s['selected_value']>=s['baseline_value'] for s in d['scenarios'])
        if d['changed']: assert any(s['selected_value']>s['baseline_value'] for s in d['scenarios'])


def test_store_decision_and_deadline_metrics(tmp_path):
    s=Store(tmp_path/'q.db')
    a=s.submit('demo',{},now=0,deadline_seconds=5,estimate_seconds=12)[0]
    b=s.submit('demo',{},now=0,deadline_seconds=8,estimate_seconds=2)[0]
    c=s.submit('demo',{},now=0,deadline_seconds=10,estimate_seconds=2)[0]
    j=s.claim('worker',now=0)
    assert j['id']==b['id']
    d=json.loads(next(e['detail'] for e in s.history(j['id']) if e['event']=='schedule_decision'))
    assert d['baseline_id']==a['id'] and d['selected_id']==b['id']
    assert s.finish(j['id'],j['lease_token'],result={},now=2)
    assert s.metrics()['deadline_completions']=={'completed':1,'on_time':1}
    assert s.get(c['id'])['state']=='queued'


def test_aging_and_soft_deadline(tmp_path):
    s=Store(tmp_path/'q.db')
    old=s.submit('demo',{},now=0,deadline_seconds=1,estimate_seconds=2)[0]
    s.submit('demo',{},now=60,deadline_seconds=10,estimate_seconds=1,priority=10)
    j=s.claim('worker',now=61)
    assert j['id']==old['id']
    assert json.loads(s.history(j['id'])[-2]['detail'])['policy']=='aging_override'
    s.finish(j['id'],j['lease_token'],result={},now=62)
    assert s.metrics()['deadline_completions']=={'completed':1,'on_time':0}


def test_api_and_idempotency(tmp_path):
    with TestClient(create_app(tmp_path/'q.db')) as c:
        body={'kind':'demo','payload':{},'deadline_seconds':30,'estimate_seconds':2}
        r=c.post('/api/jobs',json=body,headers={'Idempotency-Key':'x'})
        assert r.status_code==201
        assert c.post('/api/jobs',json=body,headers={'Idempotency-Key':'x'}).json()['id']==r.json()['id']
        assert c.post('/api/jobs',json={**body,'estimate_seconds':3},headers={'Idempotency-Key':'x'}).status_code==409
        assert c.post('/api/jobs',json={**body,'estimate_seconds':None}).status_code==422
        assert c.post('/api/jobs',json={**body,'estimate_seconds':0}).status_code==422


def test_v1_migration(tmp_path):
    s=Store(tmp_path/'q.db'); j=s.submit('demo',{},idem_key='old')[0]
    with s.connection() as c:
        c.execute('DROP INDEX deadline_idx'); c.execute('ALTER TABLE jobs DROP COLUMN deadline_at'); c.execute('ALTER TABLE jobs DROP COLUMN estimate_seconds')
    migrated=Store(s.path)
    assert migrated.submit('demo',{},idem_key='old')[0]['id']==j['id']
    assert migrated.get(j['id'])['deadline_at'] is None


def test_replay_certificate(tmp_path):
    with TestClient(create_app(tmp_path/'q.db')) as c:
        s=c.app.state.store
        s.submit('demo',{},now=0,deadline_seconds=5,estimate_seconds=12)
        s.submit('demo',{},now=0,deadline_seconds=8,estimate_seconds=2)
        chosen=s.claim('w',now=0)
        decision=c.get('/api/jobs/'+chosen['id']+'/decisions').json()['items'][0]
        assert decision['replay_verified'] is True
        from queueforge.scheduler import verify
        decision['decision']['selected_id']='tampered'
        assert not verify(decision['decision'])


def test_concurrent_deadline_claims(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    s=Store(tmp_path/'q.db')
    ids={s.submit('demo',{},now=0,deadline_seconds=20+i,estimate_seconds=2)[0]['id'] for i in range(24)}
    with ThreadPoolExecutor(max_workers=8) as pool:
        claimed=list(pool.map(lambda i:s.claim(str(i),now=1),range(24)))
    assert len({j['id'] for j in claimed})==24
    assert {j['id'] for j in claimed}==ids
