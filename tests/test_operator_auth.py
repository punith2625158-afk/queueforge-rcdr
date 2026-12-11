import pytest
from fastapi.testclient import TestClient
from queueforge.api import create_app

TOKEN = "test-only-" + "a" * 32

def test_operator_auth(monkeypatch, tmp_path):
    monkeypatch.setenv("QUEUEFORGE_API_TOKEN", TOKEN)
    with TestClient(create_app(str(tmp_path / "queue.db"))) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/").status_code == 200
        headers = {"Authorization": "Bearer " + TOKEN}
        response = client.post("/api/jobs", headers=headers, json={"kind":"sha256","payload":{"text":"example"}})
        assert response.status_code == 201
        job = response.json()["id"]
        paths = [("GET","/api/jobs"),("GET","/api/metrics"),("GET",f"/api/jobs/{job}"),
                 ("GET",f"/api/jobs/{job}/events"),("GET",f"/api/jobs/{job}/decisions"),
                 ("POST",f"/api/jobs/{job}/cancel"),("POST",f"/api/jobs/{job}/replay"),
                 ("POST","/api/jobs")]
        for method,path in paths:
            assert client.request(method,path).status_code == 401
            assert client.request(method,path,headers={"Authorization":"Bearer incorrect"}).status_code == 401
        assert client.get("/api/jobs",headers=headers).status_code == 200
        assert client.post(f"/api/jobs/{job}/cancel",headers=headers).status_code == 200

def test_short_token_rejected(monkeypatch,tmp_path):
    monkeypatch.setenv("QUEUEFORGE_API_TOKEN","short")
    with pytest.raises(ValueError, match="QUEUEFORGE_API_TOKEN"):
        create_app(str(tmp_path / "queue.db"))

def test_local_mode(monkeypatch,tmp_path):
    monkeypatch.delenv("QUEUEFORGE_API_TOKEN", raising=False)
    with TestClient(create_app(str(tmp_path / "queue.db"))) as client:
        assert client.get("/api/jobs").status_code == 200
