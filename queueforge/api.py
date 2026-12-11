import os
import json
import secrets
from pathlib import Path
from typing import Literal
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Response
from fastapi.staticfiles import StaticFiles
from starlette.responses import JSONResponse
from pydantic import BaseModel, Field, ConfigDict
from .store import Store, Conflict
from .tasks import validate
from .scheduler import verify

class JobRequest(BaseModel):
    model_config = ConfigDict(extra='forbid')
    kind: Literal['sha256','statistics','demo']
    payload: dict = Field(default_factory=dict)
    priority: int = Field(default=0,ge=0,le=10)
    max_attempts: int = Field(default=3,ge=1,le=10)
    deadline_seconds: float | None = Field(default=None,gt=0,le=86400,allow_inf_nan=False)
    estimate_seconds: float | None = Field(default=None,gt=0,le=3600,allow_inf_nan=False)

class BoundedJobBody:
    """Limit JSON submission size before the framework parses it, including chunked bodies."""
    def __init__(self, app, max_bytes=262144):
        self.app=app
        self.max_bytes=max_bytes

    async def __call__(self, scope, receive, send):
        if scope['type']!='http' or scope.get('method')!='POST' or scope.get('path')!='/api/jobs':
            await self.app(scope,receive,send)
            return
        chunks=[]
        total=0
        while True:
            message=await receive()
            if message['type']=='http.disconnect':
                return
            if message['type']!='http.request':
                continue
            chunk=message.get('body',b'')
            total+=len(chunk)
            if total>self.max_bytes:
                await JSONResponse({'detail':'Job request too large'},status_code=413)(scope,receive,send)
                return
            if chunk:chunks.append(chunk)
            if not message.get('more_body',False):break
        body=b''.join(chunks)
        pending=True
        async def replay():
            nonlocal pending
            if pending:
                pending=False
                return {'type':'http.request','body':body,'more_body':False}
            return await receive()
        await self.app(scope,replay,send)

State = Literal['queued','running','succeeded','dead','cancelled']

def public(job):
    return {k:v for k,v in job.items() if k not in ('lease_token','idem_key')}

def create_app(db_path=None):
    app = FastAPI(title='QueueForge',version='2.0.0')
    app.add_middleware(BoundedJobBody)
    store = Store(db_path or os.environ.get('QUEUEFORGE_DB','data/queueforge.db'))
    app.state.store = store
    token = os.environ.get('QUEUEFORGE_API_TOKEN')
    if token is not None and (len(token) < 32 or not token.isascii() or any(ch.isspace() for ch in token)):
        raise ValueError('QUEUEFORGE_API_TOKEN must be at least 32 non-whitespace ASCII characters')

    def require_operator(authorization: str | None = Header(default=None)):
        if token is None:
            return  # Explicitly local, backward-compatible mode.
        supplied = authorization or ''
        if not secrets.compare_digest(supplied.encode('utf-8'), ('Bearer ' + token).encode('ascii')):
            raise HTTPException(401, 'Operator token required', headers={'WWW-Authenticate':'Bearer'})

    api = APIRouter(dependencies=[Depends(require_operator)])

    @app.get('/health')
    def health():
        with store.connection() as c:
            c.execute('SELECT 1').fetchone()
        return {'status':'ok'}

    @api.post('/api/jobs',status_code=201)
    def submit(body:JobRequest,response:Response,idempotency_key:str|None=Header(default=None,max_length=128)):
        try:
            validate(body.kind,body.payload)
            job,created = store.submit(body.kind,body.payload,body.priority,body.max_attempts,idempotency_key,deadline_seconds=body.deadline_seconds,estimate_seconds=body.estimate_seconds)
        except Conflict as e:
            raise HTTPException(409,str(e)) from e
        except ValueError as e:
            raise HTTPException(422,str(e)) from e
        response.status_code = 201 if created else 200
        return public(job)

    @api.get('/api/jobs')
    def jobs(state:State|None=None,limit:int=Query(50,ge=1,le=100),before_at:float|None=Query(default=None,allow_inf_nan=False),before_id:str|None=None):
        if (before_at is None) != (before_id is None):
            raise HTTPException(422,'Provide both cursor fields')
        rows = store.list(state,limit+1,(before_at,before_id) if before_at is not None else None)
        more = len(rows)>limit; rows=rows[:limit]
        cursor = {'before_at':rows[-1]['created_at'],'before_id':rows[-1]['id']} if more else None
        return {'items':[public(j) for j in rows],'next_cursor':cursor}

    @api.get('/api/jobs/{job_id}')
    def get(job_id:str):
        job=store.get(job_id)
        if job is None: raise HTTPException(404,'Job not found')
        return public(job)

    @api.get('/api/jobs/{job_id}/events')
    def history(job_id:str):
        if store.get(job_id) is None: raise HTTPException(404,'Job not found')
        return store.history(job_id)

    @api.get('/api/jobs/{job_id}/decisions')
    def decisions(job_id:str):
        if store.get(job_id) is None: raise HTTPException(404,'Job not found')
        items=[]
        for e in store.history(job_id):
            if e['event']=='schedule_decision':
                d=json.loads(e['detail'])
                items.append({'seq':e['seq'],'at':e['at'],'decision':d,
                              'replay_verified':verify(d) if d.get('policy')=='rcdr' else None})
        return {'items':items}

    def transition(job_id,fn):
        try: job=fn(job_id)
        except Conflict as e: raise HTTPException(409,str(e)) from e
        if job is None: raise HTTPException(404,'Job not found')
        return public(job)

    @api.post('/api/jobs/{job_id}/cancel')
    def cancel(job_id:str): return transition(job_id,store.cancel)

    @api.post('/api/jobs/{job_id}/replay')
    def replay(job_id:str): return transition(job_id,store.replay)

    @api.get('/api/metrics')
    def metrics(): return store.metrics()

    app.include_router(api)
    app.mount('/',StaticFiles(directory=Path(__file__).parent/'static',html=True),name='dashboard')
    return app
