from __future__ import annotations

import datetime as dt
import os
import threading
import time
from collections import defaultdict, deque
from typing import Any, Callable, Dict, Optional
from urllib.parse import quote_plus

from fastapi import Depends, FastAPI, Header, HTTPException, Path, Query, Response

ROLE_QUOTAS = {"admin": 1000, "analyst": 120, "partner": 30}
ROLE_SCOPES = {"partner": {"metrics"}, "analyst": {"metrics", "alerts", "accounts", "graph", "model"},
               "admin": {"metrics", "alerts", "accounts", "graph", "model"}}

app = FastAPI(
    title="API Plateforme anti-fraude",
    version="1.0.0",
    description="Exposition des résultats du pipeline Big Data (Kafka -> Spark -> HDFS -> MongoDB/PostgreSQL) "
                "et des explications générées par l'agent IA. Authentification par clé d'API (`X-API-Key`).",
)


def parse_api_keys(raw: str) -> Dict[str, str]:
    keys = {}
    for item in filter(None, (x.strip() for x in raw.split(","))):
        role, _, key = item.partition(":")
        if role in ROLE_QUOTAS and key:
            keys[key] = role
    return keys


API_KEYS = parse_api_keys(os.environ.get("API_KEYS", ""))
_mongo_db = None
_lock = threading.Lock()


def get_db():
    global _mongo_db
    if _mongo_db is None:
        from pymongo import MongoClient
        user, pwd = os.environ.get("MONGO_API_USER", "api_reader"), os.environ.get("MONGO_API_PASSWORD", "")
        uri = os.environ.get("API_MONGO_URI") or \
            f"mongodb://{quote_plus(user)}:{quote_plus(pwd)}@mongodb:27017/frauddb?authSource=frauddb"
        _mongo_db = MongoClient(uri, serverSelectionTimeoutMS=3000)["frauddb"]
    return _mongo_db


def pg_query(sql: str, params: tuple = ()) -> list:
    import psycopg2
    import psycopg2.extras
    conn = psycopg2.connect(host=os.environ.get("PG_HOST", "postgres"), port=int(os.environ.get("PG_PORT", 5432)),
                            dbname=os.environ.get("POSTGRES_DB", "frauddb"),
                            user=os.environ.get("PG_API_USER", "api_reader"),
                            password=os.environ.get("PG_API_PASSWORD", ""), connect_timeout=3)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()


class RateLimiter:
    def __init__(self):
        self.hits: Dict[str, deque] = defaultdict(deque)

    def check(self, key: str, limit: int) -> tuple[bool, int, int]:
        now = time.monotonic()
        with _lock:
            q = self.hits[key]
            while q and now - q[0] > 60:
                q.popleft()
            if len(q) >= limit:
                return False, 0, int(60 - (now - q[0])) + 1
            q.append(now)
            return True, limit - len(q), 0


limiter = RateLimiter()


def require(scope: str) -> Callable:
    def dependency(response: Response, x_api_key: Optional[str] = Header(default=None)) -> str:
        if not x_api_key or x_api_key not in API_KEYS:
            raise HTTPException(status_code=401, detail="Clé d'API absente ou invalide (en-tête X-API-Key)",
                                headers={"WWW-Authenticate": "ApiKey"})
        role = API_KEYS[x_api_key]
        limit = ROLE_QUOTAS[role]
        allowed, remaining, retry_after = limiter.check(x_api_key, limit)
        if not allowed:
            raise HTTPException(status_code=429, detail=f"Quota dépassé ({limit} requêtes/minute pour le rôle {role})",
                                headers={"Retry-After": str(retry_after), "X-RateLimit-Limit": str(limit),
                                         "X-RateLimit-Remaining": "0"})
        if scope not in ROLE_SCOPES[role]:
            raise HTTPException(status_code=403, detail=f"Le rôle '{role}' n'a pas accès à cette ressource")
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        return role
    return dependency


def clean(doc: Any) -> Any:
    if isinstance(doc, dict):
        return {k: clean(v) for k, v in doc.items()}
    if isinstance(doc, list):
        return [clean(v) for v in doc]
    if isinstance(doc, (dt.datetime, dt.date)):
        return doc.isoformat()
    if type(doc).__name__ in ("ObjectId", "Decimal"):
        return str(doc) if type(doc).__name__ == "ObjectId" else float(doc)
    return doc


@app.get("/health", tags=["Supervision"], summary="État de l'API et des bases")
def health() -> dict:
    status = {"api": "ok", "time": dt.datetime.now(dt.timezone.utc).isoformat()}
    try:
        get_db().command("ping")
        status["mongodb"] = "ok"
    except Exception as exc:
        status["mongodb"] = f"indisponible : {type(exc).__name__}"
    try:
        pg_query("SELECT 1 AS ok")
        status["postgres"] = "ok"
    except Exception as exc:
        status["postgres"] = f"indisponible : {type(exc).__name__}"
    return status


@app.get("/api/v1/metrics/minute", tags=["Indicateurs temps réel"],
         summary="Volume et montant des transactions par minute (Spark Streaming)")
def metrics_minute(limit: int = Query(60, ge=1, le=1000), role: str = Depends(require("metrics"))):
    docs = get_db()["stream_metrics_minute"].find({}, {"batch_id": 0}).sort("window_start", -1).limit(limit)
    return {"count": limit, "items": clean(list(docs))}


@app.get("/api/v1/metrics/types", tags=["Indicateurs temps réel"], summary="Montant total par type d'opération")
def metrics_types(role: str = Depends(require("metrics"))):
    return {"items": clean(list(get_db()["stream_metrics_by_type"].find({}, {"batch_id": 0}).sort("total_amount", -1)))}


@app.get("/api/v1/pipeline/runs", tags=["Supervision"], summary="Dernières exécutions des jobs et indicateurs")
def pipeline_runs(role: str = Depends(require("metrics"))):
    return {"items": clean(list(get_db()["pipeline_runs"].find({})))}


@app.get("/api/v1/alerts", tags=["Alertes de fraude"], summary="Alertes émises par le modèle, triées par risque")
def list_alerts(limit: int = Query(20, ge=1, le=500), offset: int = Query(0, ge=0),
                min_score: float = Query(0.0, ge=0.0, le=1.0), role: str = Depends(require("alerts"))):
    coll = get_db()["fraud_alerts"]
    query = {"risk_score": {"$gte": min_score}}
    items = list(coll.find(query, {"ground_truth": 0}).sort("risk_score", -1).skip(offset).limit(limit))
    return {"total": coll.count_documents(query), "offset": offset, "limit": limit, "items": clean(items)}


@app.get("/api/v1/alerts/{transaction_id}", tags=["Alertes de fraude"],
         summary="Détail d'une alerte avec l'explication et l'email générés par l'agent IA")
def get_alert(transaction_id: str = Path(..., pattern=r"^[A-Z]{2}\d{6,10}$"), role: str = Depends(require("alerts"))):
    db = get_db()
    alert = db["fraud_alerts"].find_one({"_id": transaction_id}, {"ground_truth": 0})
    if not alert:
        raise HTTPException(status_code=404, detail="Alerte introuvable")
    explanation = db["fraud_explanations"].find_one({"_id": transaction_id},
                                                    {"advisor_explanation": 1, "client_email": 1, "generator": 1,
                                                     "evaluation": 1, "generated_at": 1})
    return clean({"alert": alert, "explanation": explanation})


@app.get("/api/v1/accounts/{account_id}", tags=["Comptes"],
         summary="Profil d'un compte (référentiel PostgreSQL) et ses dernières opérations")
def get_account(account_id: str = Path(..., pattern=r"^[CM]\d{6,12}$"), role: str = Depends(require("accounts"))):
    profile = pg_query("SELECT * FROM v_account_activity WHERE account_id = %s", (account_id,))
    if not profile:
        raise HTTPException(status_code=404, detail="Compte introuvable")
    last = pg_query("""SELECT transaction_id, event_time, type_code, amount, orig_account_id, dest_account_id
                       FROM transactions WHERE orig_account_id = %s OR dest_account_id = %s
                       ORDER BY event_time DESC LIMIT 10""", (account_id, account_id))
    return clean({"profile": profile[0], "last_transactions": last})


@app.get("/api/v1/graph/hubs", tags=["Analyse de réseau"],
         summary="Hubs du réseau de virements (degré entrant, PageRank, communauté)")
def graph_hubs(limit: int = Query(10, ge=1, le=100), role: str = Depends(require("graph"))):
    return {"items": clean(list(get_db()["graph_hubs"].find({}).sort("rank", 1).limit(limit)))}


@app.get("/api/v1/graph/communities", tags=["Analyse de réseau"], summary="Communautés du réseau suspect (Louvain)")
def graph_communities(limit: int = Query(20, ge=1, le=200), role: str = Depends(require("graph"))):
    docs = get_db()["graph_communities"].find({}, {"members": 0}).sort("size", -1).limit(limit)
    return {"items": clean(list(docs))}


@app.get("/api/v1/model/metrics", tags=["Modèle IA"], summary="Performances des modèles comparés")
def model_metrics(role: str = Depends(require("model"))):
    docs = get_db()["ml_metrics"].find({}, {"tuning": 0})
    return {"items": clean(list(docs))}
