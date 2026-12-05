import pytest
from fastapi.testclient import TestClient
from queueforge.api import create_app
from queueforge.store import Store
from queueforge.scheduler import verify

@pytest.mark.parametrize("key", ["", "   "])
def test_blank_idempotency_rejected(tmp_path,key):
    s=Store(tmp_path/"q.db")
    with pytest.raises(ValueError): s.submit("demo",{},idem_key=key)
    assert s.metrics()["total"]==0

@pytest.mark.parametrize("lease", [0,-1,float("inf"),float("nan")])
def test_invalid_lease_rejected(tmp_path,lease):
    s=Store(tmp_path/"q.db");j,_=s.submit("demo",{},now=0)
    with pytest.raises(ValueError): s.claim("w",lease,now=0)
    a=s.claim("w",now=0)
    with pytest.raises(ValueError): s.heartbeat(j["id"],a["lease_token"],lease,now=1)

def test_api_blank_idempotency_and_nonfinite_cursor(tmp_path):
    with TestClient(create_app(tmp_path/"q.db")) as c:
        assert c.post("/api/jobs",json={"kind":"demo"},headers={"Idempotency-Key":""}).status_code==422
        assert c.get("/api/jobs?before_at=nan&before_id=x").status_code==422
    assert not verify(None)
