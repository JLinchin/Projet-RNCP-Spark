"""Tests de l'API : authentification, autorisations par rôle, quotas, sérialisation."""
import importlib
import os

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")
mongomock = pytest.importorskip("mongomock")

KEYS = "admin:k-admin,analyst:k-analyst,partner:k-partner"


@pytest.fixture
def client(monkeypatch):
    from fastapi.testclient import TestClient
    monkeypatch.setenv("API_KEYS", KEYS)
    import main
    importlib.reload(main)
    db = mongomock.MongoClient()["frauddb"]
    db.fraud_alerts.insert_many([
        {"_id": "TX00000001", "transaction_id": "TX00000001", "risk_score": 0.98, "amount": 1000.0,
         "type": "TRANSFER", "reasons": ["Solde vidé"], "ground_truth": 1},
        {"_id": "TX00000002", "transaction_id": "TX00000002", "risk_score": 0.55, "amount": 50.0,
         "type": "CASH_OUT", "reasons": ["Nuit"], "ground_truth": 0}])
    db.stream_metrics_by_type.insert_one({"_id": "TRANSFER", "type": "TRANSFER", "tx_count": 10, "total_amount": 5.0})
    monkeypatch.setattr(main, "_mongo_db", db)
    return TestClient(main.app)


def test_sans_cle_401(client):
    assert client.get("/api/v1/alerts").status_code == 401


def test_cle_invalide_401(client):
    assert client.get("/api/v1/alerts", headers={"X-API-Key": "nope"}).status_code == 401


def test_partner_limite_aux_indicateurs(client):
    assert client.get("/api/v1/metrics/types", headers={"X-API-Key": "k-partner"}).status_code == 200
    assert client.get("/api/v1/alerts", headers={"X-API-Key": "k-partner"}).status_code == 403


def test_alertes_triees_sans_verite_terrain(client):
    r = client.get("/api/v1/alerts?min_score=0.5", headers={"X-API-Key": "k-analyst"})
    assert r.status_code == 200
    body = r.json()
    assert [a["_id"] for a in body["items"]] == ["TX00000001", "TX00000002"]
    assert all("ground_truth" not in a for a in body["items"])
    assert r.headers["X-RateLimit-Limit"] == "120"


def test_detail_alerte_et_404(client):
    h = {"X-API-Key": "k-admin"}
    assert client.get("/api/v1/alerts/TX00000001", headers=h).json()["alert"]["risk_score"] == 0.98
    assert client.get("/api/v1/alerts/TX99999999", headers=h).status_code == 404
    assert client.get("/api/v1/alerts/abc", headers=h).status_code == 422


def test_quota_429(client):
    codes = [client.get("/api/v1/metrics/types", headers={"X-API-Key": "k-partner"}).status_code for _ in range(35)]
    assert codes.count(200) == 30 and codes[-1] == 429
