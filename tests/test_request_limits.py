import asyncio
import json
from fastapi.testclient import TestClient
from queueforge.api import create_app, BoundedJobBody

def test_large_job_rejected(monkeypatch,tmp_path):
    monkeypatch.delenv('QUEUEFORGE_API_TOKEN',raising=False)
    with TestClient(create_app(str(tmp_path/'jobs.db'))) as client:
        assert client.post('/api/jobs',content=b'x'*262145,headers={'Content-Type':'application/json'}).status_code==413
        assert client.post('/api/jobs',json={'kind':'sha256','payload':{'text':'valid'}}).status_code==201

def test_chunked_overflow_never_reaches_application():
    async def scenario():
        messages=iter([{'type':'http.request','body':b'a'*6,'more_body':True},
                       {'type':'http.request','body':b'b'*6,'more_body':False}])
        sent=[]
        async def receive():return next(messages)
        async def send(message):sent.append(message)
        async def app(scope,receive,send):raise AssertionError('oversized request reached application')
        scope={'type':'http','method':'POST','path':'/api/jobs'}
        await BoundedJobBody(app,max_bytes=10)(scope,receive,send)
        assert sent[0]['status']==413
    asyncio.run(scenario())
