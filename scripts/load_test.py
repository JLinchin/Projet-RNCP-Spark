"""
Tests de charge, d'intégrité et de sécurité des bases et de l'API.

  * PostgreSQL : requêtes concurrentes (lecture par clé, vue d'activité,
    agrégat journalier, jointure des alertes) -> latences p50/p95/p99, débit
  * Intégrité : clés étrangères orphelines, unicité, cohérence entre les
    indicateurs calculés EN STREAMING (MongoDB) et les données chargées EN
    BATCH (PostgreSQL) -> preuve qu'aucune transaction n'est perdue ni doublée
  * MongoDB : requêtes concurrentes sur le Data Lab
  * API : charge (clé admin), 401 sans clé, 403 hors périmètre, 429 au-delà du quota
Résultats : output/perf/load_test.json
"""
from __future__ import annotations

import json
import os
import random
import statistics
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Dict, List

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
from common import (get_logger, get_mongo_db, load_config, output_dir,  # noqa: E402
                    pg_connection, record_run, write_json)

log = get_logger("loadtest")


def percentiles(lat_ms: List[float]) -> Dict[str, float]:
    s = sorted(lat_ms)
    pick = lambda q: round(s[min(len(s) - 1, int(q * len(s)))], 2) if s else None  # noqa: E731
    return {"n": len(s), "p50_ms": pick(0.50), "p95_ms": pick(0.95), "p99_ms": pick(0.99),
            "mean_ms": round(statistics.mean(s), 2) if s else None}


def run_concurrent(task: Callable[[int], None], n: int, workers: int) -> Dict[str, float]:
    latencies: List[float] = []
    errors = 0

    def one(i):
        nonlocal errors
        t = time.perf_counter()
        try:
            task(i)
            latencies.append((time.perf_counter() - t) * 1000)
        except Exception:
            errors += 1

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(one, range(n)))
    elapsed = time.perf_counter() - t0
    return {**percentiles(latencies), "errors": errors, "throughput_req_s": round(n / elapsed, 1), "workers": workers}


def postgres_tests(cfg) -> dict:
    import psycopg2
    from common import pg_params
    with pg_connection(cfg) as conn, conn.cursor() as c:
        c.execute("SELECT transaction_id FROM transactions TABLESAMPLE SYSTEM (5) LIMIT 500")
        tx_ids = [r[0] for r in c.fetchall()] or ["TX00000001"]
        c.execute("SELECT account_id FROM accounts ORDER BY random() LIMIT 500")
        accounts = [r[0] for r in c.fetchall()] or ["C0"]

    queries = [
        ("lecture_par_cle", "SELECT * FROM transactions WHERE transaction_id = %s", lambda: (random.choice(tx_ids),)),
        ("activite_compte", "SELECT * FROM v_account_activity WHERE account_id = %s", lambda: (random.choice(accounts),)),
        ("historique_compte", "SELECT * FROM transactions WHERE orig_account_id = %s ORDER BY event_time DESC LIMIT 20",
         lambda: (random.choice(accounts),)),
        ("synthese_journaliere", "SELECT * FROM v_daily_type_summary", lambda: ()),
        ("alertes_detail", "SELECT * FROM v_alert_details ORDER BY risk_score DESC LIMIT 20", lambda: ()),
    ]
    params = pg_params(cfg)
    pool = {}

    def task(i):
        name, sql, args = queries[i % len(queries)]
        conn = pool.get(threading_id())
        if conn is None:
            conn = psycopg2.connect(connect_timeout=5, **params)
            conn.autocommit = True
            pool[threading_id()] = conn
        with conn.cursor() as cur:
            cur.execute(sql, args())
            cur.fetchall()

    result = {"mixed_workload": run_concurrent(task, 2000, 8)}
    per_query = {}
    with pg_connection(cfg) as conn, conn.cursor() as c:
        for name, sql, args in queries:
            lat = []
            for _ in range(100):
                t = time.perf_counter()
                c.execute(sql, args())
                c.fetchall()
                lat.append((time.perf_counter() - t) * 1000)
            per_query[name] = percentiles(lat)
        c.execute("EXPLAIN (FORMAT JSON) SELECT * FROM transactions WHERE orig_account_id = %s "
                  "ORDER BY event_time DESC LIMIT 20", (accounts[0],))
        plan = json.dumps(c.fetchone()[0])
        per_query["historique_compte"]["uses_index"] = "Index" in plan
    for conn in pool.values():
        conn.close()
    result["per_query"] = per_query
    return result


def threading_id() -> int:
    import threading
    return threading.get_ident()


def integrity_checks(cfg) -> dict:
    db = get_mongo_db(cfg)
    checks = {}
    with pg_connection(cfg) as conn, conn.cursor() as c:
        c.execute("""SELECT COUNT(*) FROM transactions t LEFT JOIN accounts a ON a.account_id = t.orig_account_id
                     WHERE a.account_id IS NULL""")
        checks["orphan_transactions"] = c.fetchone()[0]
        c.execute("SELECT COUNT(*) - COUNT(DISTINCT transaction_id) FROM transactions")
        checks["duplicate_transactions"] = c.fetchone()[0]
        c.execute("SELECT type_code, COUNT(*), ROUND(SUM(amount)::numeric, 2) FROM transactions GROUP BY type_code")
        batch = {r[0]: (int(r[1]), float(r[2])) for r in c.fetchall()}
        c.execute("SELECT COUNT(*) FROM transactions")
        checks["postgres_transactions"] = c.fetchone()[0]
    stream = {d["_id"]: (int(d["tx_count"]), float(d["total_amount"])) for d in db["stream_metrics_by_type"].find({})}
    gaps = {}
    for t in sorted(set(batch) | set(stream)):
        b, s = batch.get(t, (0, 0.0)), stream.get(t, (0, 0.0))
        gaps[t] = {"batch_count": b[0], "stream_count": s[0], "count_gap": b[0] - s[0],
                   "amount_gap": round(b[1] - s[1], 2)}
    checks["stream_vs_batch_by_type"] = gaps
    checks["stream_batch_consistent"] = all(g["count_gap"] == 0 and abs(g["amount_gap"]) < 1.0 for g in gaps.values())
    checks["mongo_counts"] = {name: db[name].count_documents({}) for name in
                              ("graph_nodes", "graph_edges", "fraud_alerts", "fraud_explanations",
                               "stream_metrics_minute", "pipeline_metrics")}
    minute_total = sum(d["tx_count"] for d in db["stream_metrics_minute"].find({}, {"tx_count": 1}))
    checks["minute_windows_total_tx"] = minute_total
    checks["minute_windows_consistent"] = minute_total == checks["postgres_transactions"]
    return checks


def mongo_tests(cfg) -> dict:
    db = get_mongo_db(cfg)
    sources = [d["source"] for d in db["graph_edges"].find({}, {"source": 1}).limit(500)] or ["C0"]
    ops = [
        lambda: list(db["fraud_alerts"].find({}).sort("risk_score", -1).limit(20)),
        lambda: list(db["graph_edges"].find({"source": random.choice(sources)})),
        lambda: list(db["stream_metrics_minute"].find({}).sort("window_start", -1).limit(60)),
        lambda: list(db["graph_nodes"].find({"suspect_subgraph": True}).limit(100)),
    ]
    return run_concurrent(lambda i: ops[i % len(ops)](), 1000, 8)


def http_get(url: str, key: str | None) -> int:
    req = urllib.request.Request(url, headers={"X-API-Key": key} if key else {})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            r.read()
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def api_tests(cfg) -> dict:
    base = os.environ.get("API_BASE_URL", cfg.get("api", "base_url")).rstrip("/")
    keys = {}
    for item in os.environ.get("API_KEYS", "").split(","):
        role, _, key = item.partition(":")
        keys[role.strip()] = key.strip()
    if http_get(f"{base}/health", None) != 200:
        return {"available": False}
    endpoints = ["/api/v1/metrics/minute?limit=30", "/api/v1/metrics/types", "/api/v1/alerts?limit=10",
                 "/api/v1/graph/hubs", "/api/v1/model/metrics"]
    statuses: List[int] = []

    def task(i):
        code = http_get(base + endpoints[i % len(endpoints)], keys.get("admin"))
        statuses.append(code)
        if code != 200:
            raise RuntimeError(code)

    load = run_concurrent(task, 300, 6)
    security = {
        "sans_cle_401": http_get(f"{base}/api/v1/alerts", None) == 401,
        "cle_invalide_401": http_get(f"{base}/api/v1/alerts", "fausse-cle") == 401,
        "partner_hors_perimetre_403": http_get(f"{base}/api/v1/alerts", keys.get("partner")) == 403,
    }
    burst = [http_get(f"{base}/api/v1/metrics/types", keys.get("partner")) for _ in range(40)]
    security["quota_partner_429"] = 429 in burst
    security["requetes_acceptees_avant_quota"] = burst.count(200)
    return {"available": True, "load_admin": load, "security": security}


def main() -> int:
    cfg = load_config()
    results = {}
    for name, fn in (("postgres", postgres_tests), ("integrity", integrity_checks), ("mongodb", mongo_tests),
                     ("api", api_tests)):
        try:
            t = time.perf_counter()
            results[name] = fn(cfg)
            log.info("%-10s terminé en %.1fs", name, time.perf_counter() - t)
        except Exception as exc:
            log.warning("%s : test impossible (%s)", name, exc)
            results[name] = {"error": str(exc)}
    write_json(os.path.join(output_dir(cfg, "perf"), "load_test.json"), results)
    record_run(cfg, "tests_charge", {
        "postgres_mixed": results.get("postgres", {}).get("mixed_workload"),
        "stream_batch_consistent": results.get("integrity", {}).get("stream_batch_consistent"),
        "mongodb": results.get("mongodb"), "api": results.get("api", {}).get("security")})
    log.info("Cohérence streaming/batch : %s", results.get("integrity", {}).get("stream_batch_consistent"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
