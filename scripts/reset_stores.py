"""
Remise à zéro des stockages (exécutions reproductibles et idempotentes) :
  * topic Kafka supprimé puis recréé (partitions / réplication de config.ini)
  * collections MongoDB vidées (index et règles de validation conservés)
  * tables PostgreSQL vidées (référentiels conservés)
  * marqueurs et résultats de l'exécution précédente supprimés
Le Data Lake HDFS est purgé par run.sh (commande hdfs dans le conteneur namenode).
"""
from __future__ import annotations

import glob
import os
import shutil
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
from common import get_logger, get_mongo_db, load_config, output_dir, pg_connection  # noqa: E402

log = get_logger("reset")


def reset_kafka(cfg) -> None:
    from kafka import KafkaAdminClient
    from kafka.admin import NewTopic
    from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError

    topic = cfg.get("kafka", "topic")
    admin = KafkaAdminClient(bootstrap_servers=cfg.get("kafka", "bootstrap_servers"), client_id="reset",
                             request_timeout_ms=15000)
    try:
        if topic in admin.list_topics():
            admin.delete_topics([topic])
            for _ in range(30):
                if topic not in admin.list_topics():
                    break
                time.sleep(1)
        new_topic = NewTopic(name=topic, num_partitions=cfg.getint("kafka", "partitions"),
                             replication_factor=cfg.getint("kafka", "replication_factor"),
                             topic_configs={"retention.ms": str(7 * 24 * 3600 * 1000)})
        for attempt in range(30):
            try:
                admin.create_topics([new_topic])
                break
            except TopicAlreadyExistsError:
                time.sleep(2)
            except UnknownTopicOrPartitionError:
                time.sleep(2)
        if topic not in admin.list_topics():
            raise RuntimeError(f"Impossible de recréer le topic {topic}")
        log.info("Topic Kafka '%s' prêt (%d partitions)", topic, cfg.getint("kafka", "partitions"))
    finally:
        admin.close()


def reset_mongo(cfg) -> None:
    db = get_mongo_db(cfg)
    for name in db.list_collection_names():
        db[name].delete_many({})
    log.info("MongoDB : %d collections vidées", len(db.list_collection_names()))


def reset_postgres(cfg) -> None:
    with pg_connection(cfg) as conn, conn.cursor() as c:
        c.execute("TRUNCATE fraud_alerts, fraud_predictions, ml_models, transactions, accounts RESTART IDENTITY CASCADE")
    log.info("PostgreSQL : tables de faits vidées")


def reset_outputs(cfg) -> None:
    base = output_dir(cfg)
    for marker in (".producer_done", ".streaming_ready"):
        path = os.path.join(base, marker)
        if os.path.exists(path):
            os.remove(path)
    for sub in ("logs", "gephi", "ml", "genai", "perf"):
        shutil.rmtree(os.path.join(base, sub), ignore_errors=True)
    for f in glob.glob(os.path.join(base, "RESULTATS.md")):
        os.remove(f)
    log.info("Résultats précédents supprimés (%s)", base)


def main() -> int:
    cfg = load_config()
    reset_outputs(cfg)
    reset_kafka(cfg)
    reset_mongo(cfg)
    reset_postgres(cfg)
    return 0


if __name__ == "__main__":
    sys.exit(main())
