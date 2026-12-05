import argparse
import logging
import os
import signal
import socket
import threading
import uuid
from .store import Store
from .tasks import execute

log = logging.getLogger('queueforge')

def run_job(store,job,lease_seconds=15):
    done=threading.Event()
    def keep_alive():
        while not done.wait(lease_seconds/3):
            try:
                if not store.heartbeat(job['id'],job['lease_token'],lease_seconds):
                    return
            except Exception:
                log.exception('Heartbeat failed')
    t=threading.Thread(target=keep_alive,daemon=True); t.start()
    try:
        try: result=execute(job)
        except Exception as e: accepted=store.finish(job['id'],job['lease_token'],error=str(e))
        else: accepted=store.finish(job['id'],job['lease_token'],result=result)
        log.info('Job %s completion accepted=%s',job['id'],accepted)
        return accepted
    finally:
        done.set(); t.join()

def main():
    p=argparse.ArgumentParser(); p.add_argument('--db',default=os.environ.get('QUEUEFORGE_DB','data/queueforge.db')); p.add_argument('--lease',type=float,default=15); p.add_argument('--poll',type=float,default=.3); p.add_argument('--name',default=f'{socket.gethostname()}-{uuid.uuid4().hex[:8]}'); args=p.parse_args()
    if args.lease<=0 or args.poll<=0: p.error('lease and poll must be positive')
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    store=Store(args.db); stop=threading.Event()
    def shutdown(*_): stop.set()
    signal.signal(signal.SIGINT,shutdown); signal.signal(signal.SIGTERM,shutdown)
    log.info('Worker %s started',args.name)
    while not stop.is_set():
        try:
            job=store.claim(args.name,args.lease)
            if job: run_job(store,job,args.lease)
            else: stop.wait(args.poll)
        except Exception:
            log.exception('Worker loop failed'); stop.wait(1)

if __name__=='__main__': main()
