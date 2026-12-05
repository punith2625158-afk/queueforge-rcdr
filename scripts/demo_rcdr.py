"""Deterministic virtual-clock demo exercising the real SQLite store, no sleep."""
import json
from tempfile import TemporaryDirectory
from pathlib import Path
from queueforge.store import Store
from queueforge.scheduler import verify


def main():
    with TemporaryDirectory() as d:
        s=Store(Path(d)/'demo.db'); labels={}
        for label,seconds,deadline in [('A',12,5),('B',2,8),('C',2,10)]:
            j,_=s.submit('demo',{'seconds':seconds},now=0,deadline_seconds=deadline,estimate_seconds=seconds)
            labels[j['id']]=label
        t=0
        while (j:=s.claim('demo',now=t,lease_seconds=60)) is not None:
            record=json.loads(next(e['detail'] for e in s.history(j['id']) if e['event']=='schedule_decision'))
            print(f"t={t}: EDF={labels[record['baseline_id']]} RCDR={labels[j['id']]} nominal rescued={[labels[i] for i in record['nominal_rescued']]} replay={verify(record)}")
            t+=j['estimate_seconds']; s.finish(j['id'],j['lease_token'],result={'virtual':True},now=t)
        print(s.metrics()['deadline_completions'])

if __name__=='__main__': main()
