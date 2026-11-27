"""
Vérifie que tous les services du cluster sont opérationnels avant d'exécuter
le pipeline (lancé dans le conteneur spark-master par run.sh).
Code retour 0 si les services indispensables sont prêts, 1 sinon.
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
from common import get_logger, get_mongo_db, load_config, pg_connection  # noqa: E402

log = get_logger("wait")


def http_json(url: str, timeout: int = 5):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def check_kafka(cfg):
    from kafka import KafkaAdminClient
    admin = KafkaAdminClient(bootstrap_servers=cfg.get("kafka", "bootstrap_servers"), request_timeout_ms=5000)
    topics = admin.list_topics()
    admin.close()
    return f"{len(topics)} topic(s)"


def check_hdfs(cfg):
    nn = cfg.get("hdfs", "namenode").replace("hdfs://", "").split(":")[0]
    info = http_json(f"http://{nn}:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState")["beans"][0]
    if info.get("NumLiveDataNodes", 0) < 1:
        raise RuntimeError("aucun DataNode actif")
    nninfo = http_json(f"http://{nn}:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo")["beans"][0]
    if nninfo.get("Safemode"):
        raise RuntimeError("NameNode en safe mode")
    return f"{info['NumLiveDataNodes']} DataNode(s), capacité {info.get('CapacityTotal', 0) / 1e9:.0f} Go"


def check_spark(cfg):
    state = http_json("http://spark-master:8080/json/")
    workers = state.get("aliveworkers", 0)
    if workers < 1:
        raise RuntimeError("aucun worker Spark enregistré")
    return f"{workers} worker(s), {state.get('cores', 0)} coeurs, {state.get('memory', 0)} Mo"


def check_mongo(cfg):
    get_mongo_db(cfg).command("ping")
    return "ping ok (compte applicatif)"


def check_postgres(cfg):
    with pg_connection(cfg) as conn, conn.cursor() as c:
        c.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public'")
        n = c.fetchone()[0]
    if n < 6:
        raise RuntimeError("schéma relationnel non initialisé")
    return f"{n} tables/vues"


def check_ollama(cfg):
    tags = http_json(cfg.get("genai", "ollama_url").rstrip("/") + "/api/tags")
    return f"{len(tags.get('models', []))} modèle(s) local(aux)"


def check_api(cfg):
    return http_json(cfg.get("api", "base_url").rstrip("/") + "/health").get("api", "?")


REQUIRED = [("Kafka", check_kafka), ("HDFS", check_hdfs), ("Spark", check_spark),
            ("MongoDB", check_mongo), ("PostgreSQL", check_postgres)]
OPTIONAL = [("Ollama", check_ollama), ("API REST", check_api)]


def main(timeout_s: int = 240) -> int:
    cfg = load_config()
    deadline = time.time() + timeout_s
    pending = dict(REQUIRED)
    while pending and time.time() < deadline:
        for name, fn in list(pending.items()):
            try:
                log.info("%-10s OK  - %s", name, fn(cfg))
                pending.pop(name)
            except Exception as exc:
                last = str(exc).splitlines()[0][:120]
                log.info("%-10s ... en attente (%s)", name, last)
        if pending:
            time.sleep(5)
    for name, fn in OPTIONAL:
        try:
            log.info("%-10s OK  - %s", name, fn(cfg))
        except Exception as exc:
            log.warning("%-10s indisponible (%s) - étape concernée en mode dégradé", name, str(exc)[:100])
    if pending:
        log.error("Services non prêts après %ds : %s", timeout_s, ", ".join(pending))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
