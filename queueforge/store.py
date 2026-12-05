import hashlib
import math
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from .scheduler import choose, HORIZON, MAX_READY_WAIT
from .tasks import validate

STATES = ('queued', 'running', 'succeeded', 'dead', 'cancelled')

class Conflict(Exception):
    pass

class Store:
    def __init__(self, path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self.connection() as c:
            c.execute('PRAGMA journal_mode=WAL')
            c.executescript('''
            CREATE TABLE IF NOT EXISTS jobs (
              id TEXT PRIMARY KEY, kind TEXT NOT NULL, payload TEXT NOT NULL,
              idem_key TEXT UNIQUE, fingerprint TEXT NOT NULL,
              state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','dead','cancelled')),
              priority INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
              max_attempts INTEGER NOT NULL, available_at REAL NOT NULL,
              created_at REAL NOT NULL, updated_at REAL NOT NULL,
              lease_until REAL, lease_token TEXT, worker TEXT, result TEXT, error TEXT
            );
            CREATE INDEX IF NOT EXISTS ready_idx ON jobs(state, priority DESC, available_at, created_at);
            CREATE INDEX IF NOT EXISTS lease_idx ON jobs(state, lease_until);
            CREATE TABLE IF NOT EXISTS events (
              seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES jobs(id),
              at REAL NOT NULL, event TEXT NOT NULL, detail TEXT
            );
            CREATE INDEX IF NOT EXISTS event_job_idx ON events(job_id,seq);
            ''')

        # Migrate existing v1 queues under a serialized write transaction.
        with self.write() as c:
            columns = {r['name'] for r in c.execute('PRAGMA table_info(jobs)')}
            for name in ('deadline_at', 'estimate_seconds'):
                if name not in columns:
                    c.execute(f'ALTER TABLE jobs ADD COLUMN {name} REAL')
            c.execute('CREATE INDEX IF NOT EXISTS deadline_idx ON jobs(state, deadline_at, priority DESC, available_at)')
            c.execute('CREATE INDEX IF NOT EXISTS aging_idx ON jobs(state, available_at)')

    @contextmanager
    def connection(self):
        c = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        c.row_factory = sqlite3.Row
        c.execute('PRAGMA busy_timeout=10000')
        c.execute('PRAGMA foreign_keys=ON')
        try:
            yield c
        finally:
            c.close()

    @contextmanager
    def write(self):
        with self.connection() as c:
            c.execute('BEGIN IMMEDIATE')
            try:
                yield c
                c.commit()
            except BaseException:
                c.rollback()
                raise

    @staticmethod
    def event(c, job_id, now, event, detail=None):
        c.execute('INSERT INTO events(job_id,at,event,detail) VALUES(?,?,?,?)', (job_id,now,event,detail))

    @staticmethod
    def decode(row):
        if row is None:
            return None
        d = dict(row)
        for k in ('payload','result'):
            if d[k] is not None:
                d[k] = json.loads(d[k])
        d.pop('fingerprint', None)
        return d

    def submit(self, kind, payload, priority=0, max_attempts=3, idem_key=None, now=None, deadline_seconds=None, estimate_seconds=None):
        now = time.time() if now is None else now
        if not math.isfinite(now): raise ValueError("now must be finite")
        if type(priority) is not int or not 0<=priority<=10 or type(max_attempts) is not int or not 1<=max_attempts<=10:
            raise ValueError("invalid priority or max_attempts")
        if idem_key is not None and (not isinstance(idem_key,str) or not idem_key.strip() or len(idem_key)>128):
            raise ValueError("idempotency key must be nonblank and at most 128 characters")
        if not isinstance(payload,dict): raise ValueError("payload must be an object")
        validate(kind,payload)
        encoded = json.dumps(payload, sort_keys=True, separators=(',',':'), allow_nan=False)
        for name, value, maximum in [('deadline_seconds',deadline_seconds,86400),('estimate_seconds',estimate_seconds,3600)]:
            if value is not None and (not math.isfinite(value) or not 0 < value <= maximum):
                raise ValueError(f'{name} must be positive and at most {maximum}')
        if deadline_seconds is not None and estimate_seconds is None:
            raise ValueError('Deadline jobs require estimate_seconds')
        signature = [kind,encoded,priority,max_attempts]
        if deadline_seconds is not None or estimate_seconds is not None:
            signature += [deadline_seconds,estimate_seconds]
        fingerprint = hashlib.sha256(json.dumps(signature).encode()).hexdigest()
        with self.write() as c:
            if idem_key:
                old = c.execute('SELECT * FROM jobs WHERE idem_key=?',(idem_key,)).fetchone()
                if old:
                    if old['fingerprint'] != fingerprint:
                        raise Conflict('Idempotency key already used with a different request')
                    return self.decode(old), False
            job_id = str(uuid.uuid4())
            c.execute('''INSERT INTO jobs(id,kind,payload,idem_key,fingerprint,state,priority,max_attempts,available_at,created_at,updated_at)
                        VALUES(?,?,?,?,?,'queued',?,?,?,?,?)''', (job_id,kind,encoded,idem_key,fingerprint,priority,max_attempts,now,now,now))
            c.execute('UPDATE jobs SET deadline_at=?,estimate_seconds=? WHERE id=?',
                      (now+deadline_seconds if deadline_seconds is not None else None,estimate_seconds,job_id))
            self.event(c,job_id,now,'submitted')
            return self.decode(c.execute('SELECT * FROM jobs WHERE id=?',(job_id,)).fetchone()), True

    def get(self, job_id):
        with self.connection() as c:
            return self.decode(c.execute('SELECT * FROM jobs WHERE id=?',(job_id,)).fetchone())

    def list(self, state=None, limit=50, before=None):
        clauses, params = [], []
        if state:
            clauses.append('state=?'); params.append(state)
        if before is not None:
            clauses.append('(created_at < ? OR (created_at = ? AND id < ?))'); params.extend([before[0],before[0],before[1]])
        where = ' WHERE ' + ' AND '.join(clauses) if clauses else ''
        with self.connection() as c:
            rows = c.execute('SELECT * FROM jobs'+where+' ORDER BY created_at DESC,id DESC LIMIT ?', (*params,limit)).fetchall()
            return [self.decode(r) for r in rows]

    def history(self, job_id):
        with self.connection() as c:
            return [dict(r) for r in c.execute('SELECT seq,at,event,detail FROM events WHERE job_id=? ORDER BY seq',(job_id,))]

    def _fail(self,c,row,now,error):
        terminal = row['attempts'] >= row['max_attempts']
        state = 'dead' if terminal else 'queued'
        delay = min(60, 2 ** (row['attempts']-1))
        c.execute('''UPDATE jobs SET state=?,available_at=?,updated_at=?,lease_until=NULL,lease_token=NULL,worker=NULL,error=? WHERE id=?''',
                  (state,now if terminal else now+delay,now,error[:1000],row['id']))
        self.event(c,row['id'],now,'dead_lettered' if terminal else 'retry_scheduled',error[:1000])

    def claim(self, worker, lease_seconds=15, now=None):
        now = time.time() if now is None else now
        if not math.isfinite(now) or not math.isfinite(lease_seconds) or lease_seconds<=0:
            raise ValueError("finite clock and positive finite lease required")
        with self.write() as c:
            expired = c.execute("SELECT * FROM jobs WHERE state='running' AND lease_until<=? ORDER BY lease_until LIMIT 100",(now,)).fetchall()
            for row in expired:
                self.event(c,row['id'],now,'lease_expired',row['worker'])
                self._fail(c,row,now,'Worker lease expired')
            # The forecast and decision event are committed atomically with the claim.
            # No job is dropped for missing a soft deadline.
            decision = None
            row = c.execute("SELECT * FROM jobs WHERE state='queued' AND available_at<=? ORDER BY available_at,created_at,id LIMIT 1",(now-MAX_READY_WAIT,)).fetchone()
            if row is not None:
                decision = {'policy':'aging_override','selected_id':row['id'],'reason':'ready wait threshold reached'}
            else:
                candidates = c.execute("SELECT * FROM jobs WHERE state='queued' AND available_at<=? AND deadline_at IS NOT NULL ORDER BY deadline_at,priority DESC,available_at,id LIMIT ?",(now,HORIZON)).fetchall()
                if candidates:
                    row, decision = choose(candidates,now)
                else:
                    row = c.execute("SELECT * FROM jobs WHERE state='queued' AND available_at<=? ORDER BY priority DESC,available_at,created_at,id LIMIT 1",(now,)).fetchone()
            if row is None:
                return None
            token = str(uuid.uuid4())
            c.execute("UPDATE jobs SET state='running',attempts=attempts+1,lease_until=?,lease_token=?,worker=?,updated_at=? WHERE id=?",(now+lease_seconds,token,worker,now,row['id']))
            if decision is not None:
                self.event(c,row['id'],now,'schedule_decision',json.dumps(decision,separators=(',',':')))
            self.event(c,row['id'],now,'claimed',worker)
            return self.decode(c.execute('SELECT * FROM jobs WHERE id=?',(row['id'],)).fetchone())

    def heartbeat(self,job_id,token,lease_seconds=15,now=None):
        now = time.time() if now is None else now
        if not math.isfinite(now) or not math.isfinite(lease_seconds) or lease_seconds<=0:
            raise ValueError("finite clock and positive finite lease required")
        with self.write() as c:
            return c.execute("UPDATE jobs SET lease_until=?,updated_at=? WHERE id=? AND state='running' AND lease_token=? AND lease_until>?",(now+lease_seconds,now,job_id,token,now)).rowcount == 1

    def finish(self,job_id,token,result=None,error=None,now=None):
        now = time.time() if now is None else now
        with self.write() as c:
            row = c.execute("SELECT * FROM jobs WHERE id=? AND state='running' AND lease_token=? AND lease_until>?",(job_id,token,now)).fetchone()
            if not row:
                return False
            if error is not None:
                self._fail(c,row,now,str(error))
            else:
                c.execute("UPDATE jobs SET state='succeeded',result=?,error=NULL,lease_token=NULL,lease_until=NULL,worker=NULL,updated_at=? WHERE id=?",(json.dumps(result,allow_nan=False),now,job_id))
                self.event(c,job_id,now,'succeeded')
            return True

    def cancel(self,job_id,now=None):
        now = time.time() if now is None else now
        with self.write() as c:
            row = c.execute('SELECT * FROM jobs WHERE id=?',(job_id,)).fetchone()
            if not row:
                return None
            if row['state'] not in ('queued','running','cancelled'):
                raise Conflict('Only queued or running jobs can be cancelled')
            if row['state'] != 'cancelled':
                c.execute("UPDATE jobs SET state='cancelled',lease_token=NULL,lease_until=NULL,worker=NULL,updated_at=? WHERE id=?",(now,job_id))
                self.event(c,job_id,now,'cancelled')
            return self.decode(c.execute('SELECT * FROM jobs WHERE id=?',(job_id,)).fetchone())

    def replay(self,job_id,now=None):
        now = time.time() if now is None else now
        with self.write() as c:
            row = c.execute('SELECT * FROM jobs WHERE id=?',(job_id,)).fetchone()
            if not row:
                return None
            if row['state'] != 'dead':
                raise Conflict('Only dead-lettered jobs can be replayed')
            c.execute("UPDATE jobs SET state='queued',attempts=0,available_at=?,updated_at=?,error=NULL WHERE id=?",(now,now,job_id))
            self.event(c,job_id,now,'replayed')
            return self.decode(c.execute('SELECT * FROM jobs WHERE id=?',(job_id,)).fetchone())

    def metrics(self):
        with self.connection() as c:
            counts = {s:0 for s in STATES}
            counts.update({r['state']:r['n'] for r in c.execute('SELECT state,COUNT(*) n FROM jobs GROUP BY state')})
            events = {r['event']:r['n'] for r in c.execute('SELECT event,COUNT(*) n FROM events GROUP BY event')}
            ready = c.execute("SELECT COUNT(*) FROM jobs WHERE state='queued' AND available_at<=?",(time.time(),)).fetchone()[0]
            deadline = dict(c.execute("SELECT COUNT(*) AS completed, COALESCE(SUM(updated_at<=deadline_at),0) AS on_time FROM jobs WHERE state='succeeded' AND deadline_at IS NOT NULL").fetchone())
            return {'states':counts,'ready':ready,'events':events,'total':sum(counts.values()),'deadline_completions':deadline}
