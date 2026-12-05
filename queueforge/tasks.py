import hashlib
import statistics
import time

KINDS = ('sha256','statistics','demo')

def validate(kind,payload):
    if kind == 'sha256':
        if set(payload) != {'text'} or not isinstance(payload['text'],str) or len(payload['text']) > 20000:
            raise ValueError('sha256 requires text (max 20,000 characters)')
    elif kind == 'statistics':
        values = payload.get('values')
        if set(payload) != {'values'} or not isinstance(values,list) or not 1 <= len(values) <= 5000 or any(type(v) not in (int,float) or not -1e12 <= v <= 1e12 for v in values):
            raise ValueError('statistics requires 1–5,000 finite numbers in [-1e12, 1e12]')
    elif kind == 'demo':
        seconds, failures = payload.get('seconds',1), payload.get('fail_until',0)
        if set(payload)-{'seconds','fail_until'} or type(seconds) not in (int,float) or not 0 <= seconds <= 30 or type(failures) is not int or not 0 <= failures <= 10:
            raise ValueError('demo accepts seconds (0–30) and integer fail_until (0–10)')
    else:
        raise ValueError('Unknown job kind')

def execute(job):
    p = job['payload']; kind = job['kind']
    if kind == 'sha256':
        return {'sha256':hashlib.sha256(p['text'].encode()).hexdigest()}
    if kind == 'statistics':
        v = p['values']
        return {'count':len(v),'mean':statistics.mean(v),'median':statistics.median(v),'min':min(v),'max':max(v)}
    if kind == 'demo':
        time.sleep(p.get('seconds',1))
        if job['attempts'] <= p.get('fail_until',0):
            raise RuntimeError('Intentional demo failure')
        return {'message':'Demo complete','attempt':job['attempts']}
    raise ValueError('Unknown job kind')
