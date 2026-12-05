"""Local multi-process queue benchmark, not an HTTP or production load test."""
import argparse
import json
import multiprocessing as mp
import tempfile
import time
from pathlib import Path
from queueforge.store import Store
from queueforge.tasks import execute

def consume(path, name):
    store = Store(path)
    while True:
        job = store.claim(name, lease_seconds=30)
        if job is None:
            return
        assert store.finish(job['id'],job['lease_token'],result=execute(job))

def main():
    p=argparse.ArgumentParser(); p.add_argument('--jobs',type=int,default=1000); p.add_argument('--workers',type=int,default=4); args=p.parse_args()
    if min(args.jobs,args.workers)<1: p.error('positive jobs and workers required')
    with tempfile.TemporaryDirectory() as tmp:
        path=str(Path(tmp)/'benchmark.db'); store=Store(path)
        start=time.perf_counter()
        for i in range(args.jobs): store.submit('sha256',{'text':str(i)},idem_key=str(i))
        submit=time.perf_counter()-start
        start=time.perf_counter()
        workers=[mp.Process(target=consume,args=(path,f'bench-{i}')) for i in range(args.workers)]
        for w in workers: w.start()
        for w in workers: w.join()
        duration=time.perf_counter()-start; m=store.metrics()
        assert all(w.exitcode==0 for w in workers)
        assert m['states']['succeeded']==args.jobs and m['events']['claimed']==args.jobs
        print(json.dumps({'jobs':args.jobs,'workers':args.workers,'submit_seconds':round(submit,3),'processing_seconds':round(duration,3),'jobs_per_second':round(args.jobs/duration,1),'successful':m['states']['succeeded'],'claims':m['events']['claimed']},indent=2))

if __name__=='__main__': main()
