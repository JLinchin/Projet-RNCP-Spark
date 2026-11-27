"""
Utilitaires partagés par tous les composants Python du projet (jobs Spark,
producteur Kafka, export Gephi, agent IA, scripts) :
  - lecture de la configuration (config/config.ini + variables d'environnement)
  - chaînes de connexion MongoDB / PostgreSQL / HDFS
  - écriture de DataFrames Spark vers MongoDB et PostgreSQL
  - journalisation des exécutions (traçabilité des pipelines)

PySpark n'est importé qu'à la demande : le module est aussi utilisé par des
scripts Python "purs" (producteur, agent IA...).
"""
from __future__ import annotations

import configparser
import datetime as _dt
import decimal
import json
import logging
import os
import time
from contextlib import contextmanager
from typing import Any, Dict, Iterable, Optional
from urllib.parse import quote_plus

PROJECT_HOME = os.environ.get(
    "PROJECT_HOME", os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
)
CONFIG_PATH = os.environ.get("FRAUD_CONFIG", os.path.join(PROJECT_HOME, "config", "config.ini"))

_MONGOMOCK_CLIENT = None


def load_config(path: str = CONFIG_PATH) -> configparser.ConfigParser:
    cfg = configparser.ConfigParser(inline_comment_prefixes=("#", ";"))
    if not cfg.read(path, encoding="utf-8"):
        raise FileNotFoundError(f"Fichier de configuration introuvable : {path}")
    return cfg


def get_logger(name: str) -> logging.Logger:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
                        datefmt="%H:%M:%S")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger("kafka").setLevel(logging.WARNING)
    return logging.getLogger(name)


def output_dir(cfg, *parts: str) -> str:
    base = os.environ.get("FRAUD_OUTPUT_DIR", cfg.get("general", "output_dir", fallback=os.path.join(PROJECT_HOME, "output")))
    path = os.path.join(base, *parts)
    os.makedirs(path, exist_ok=True)
    return path


def lake_path(cfg, key: str) -> str:
    """Chemin complet dans le Data Lake (HDFS en cluster, file:// en test local)."""
    root = os.environ.get("FRAUD_LAKE_ROOT", cfg.get("hdfs", "namenode"))
    return root.rstrip("/") + cfg.get("hdfs", key)


def mongo_uri(cfg, role: str = "app") -> str:
    if os.environ.get("MONGO_URI"):
        return os.environ["MONGO_URI"]
    prefix = "MONGO_API" if role == "api" else "MONGO_APP"
    user = os.environ.get(f"{prefix}_USER", "fraud_app")
    pwd = os.environ.get(f"{prefix}_PASSWORD", "")
    db = cfg.get("mongodb", "database")
    host, port = cfg.get("mongodb", "host"), cfg.get("mongodb", "port")
    return f"mongodb://{quote_plus(user)}:{quote_plus(pwd)}@{host}:{port}/{db}?authSource={db}"


def mongo_db_name(cfg) -> str:
    return cfg.get("mongodb", "database")


def get_mongo_client(cfg, role: str = "app"):
    """Client pymongo ; MONGO_URI=mongomock:// active une base en mémoire (tests)."""
    global _MONGOMOCK_CLIENT
    uri = mongo_uri(cfg, role)
    if uri.startswith("mongomock://"):
        import mongomock
        if _MONGOMOCK_CLIENT is None:
            _MONGOMOCK_CLIENT = mongomock.MongoClient()
        return _MONGOMOCK_CLIENT
    from pymongo import MongoClient
    return MongoClient(uri, serverSelectionTimeoutMS=10_000, appname="fraud-platform")


def get_mongo_db(cfg, role: str = "app"):
    return get_mongo_client(cfg, role)[mongo_db_name(cfg)]


def to_bson_safe(value: Any) -> Any:
    """Convertit récursivement les types Python/Spark non encodables en BSON."""
    if isinstance(value, dict):
        return {k: to_bson_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [to_bson_safe(v) for v in value]
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, _dt.datetime):
        return value if value.tzinfo else value.replace(tzinfo=_dt.timezone.utc)
    if isinstance(value, _dt.date):
        return _dt.datetime(value.year, value.month, value.day, tzinfo=_dt.timezone.utc)
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        try:
            return value.item()
        except Exception:  # pragma: no cover
            return value
    return value


def upsert_documents(collection, docs: Iterable[dict], batch_size: int = 1000) -> int:
    """Upsert idempotent par _id (relancer un job ne crée pas de doublons)."""
    from pymongo import ReplaceOne
    ops, written = [], 0
    for doc in docs:
        doc = to_bson_safe(doc)
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(ops) >= batch_size:
            collection.bulk_write(ops, ordered=False)
            written += len(ops)
            ops = []
    if ops:
        collection.bulk_write(ops, ordered=False)
        written += len(ops)
    return written


def write_mongo_df(df, cfg, collection: str, mode: str = "overwrite", batch_size: int = 1000) -> int:
    """Écrit un DataFrame Spark dans MongoDB (colonne _id obligatoire).

    En cluster, chaque executor écrit sa partition directement dans MongoDB
    (écriture distribuée, upserts groupés). En mode test (mongomock) les
    données sont collectées sur le driver."""
    db = get_mongo_db(cfg)
    if mode == "overwrite":
        db[collection].delete_many({})
    uri = mongo_uri(cfg)
    if uri.startswith("mongomock://"):
        docs = [to_bson_safe(r.asDict(recursive=True)) for r in df.toLocalIterator()]
        if mode == "overwrite" and docs:
            db[collection].insert_many(docs)
            return len(docs)
        return upsert_documents(db[collection], docs, batch_size)

    db_name = mongo_db_name(cfg)

    def _write_partition(rows):
        import datetime as dt
        import decimal as dec
        from pymongo import MongoClient, ReplaceOne

        def safe(v):
            if isinstance(v, dict):
                return {k: safe(x) for k, x in v.items()}
            if isinstance(v, (list, tuple)):
                return [safe(x) for x in v]
            if isinstance(v, dec.Decimal):
                return float(v)
            if isinstance(v, dt.datetime):
                return v
            if isinstance(v, dt.date):
                return dt.datetime(v.year, v.month, v.day)
            return v

        client = MongoClient(uri, serverSelectionTimeoutMS=10_000)
        coll = client[db_name][collection]
        ops, n = [], 0
        for row in rows:
            doc = safe(row.asDict(recursive=True))
            ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
            if len(ops) >= batch_size:
                coll.bulk_write(ops, ordered=False)
                n += len(ops)
                ops = []
        if ops:
            coll.bulk_write(ops, ordered=False)
        client.close()

    df.foreachPartition(_write_partition)
    return db[collection].estimated_document_count()


def pg_params(cfg, role: str = "app") -> Dict[str, Any]:
    if role == "api":
        user = os.environ.get("PG_API_USER", "api_reader")
        pwd = os.environ.get("PG_API_PASSWORD", "")
    else:
        user = os.environ.get("POSTGRES_USER", "fraud_app")
        pwd = os.environ.get("POSTGRES_PASSWORD", "")
    return {
        "host": os.environ.get("PG_HOST", cfg.get("postgres", "host")),
        "port": int(os.environ.get("PG_PORT", cfg.get("postgres", "port"))),
        "dbname": os.environ.get("PG_DATABASE", cfg.get("postgres", "database")),
        "user": user,
        "password": pwd,
    }


@contextmanager
def pg_connection(cfg, role: str = "app"):
    import psycopg2
    conn = psycopg2.connect(connect_timeout=10, **pg_params(cfg, role))
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def jdbc_url(cfg) -> str:
    p = pg_params(cfg)
    return f"jdbc:postgresql://{p['host']}:{p['port']}/{p['dbname']}?reWriteBatchedInserts=true"


def write_postgres_df(df, cfg, table: str, num_partitions: int = 4) -> int:
    """Insère un DataFrame dans une table PostgreSQL existante.

    Cluster : JDBC parallèle (batchs de 5000 lignes, inserts réécrits en
    multi-valeurs). Test local (FRAUD_PG_MODE=psycopg) : insertion psycopg2."""
    if os.environ.get("FRAUD_PG_MODE") == "psycopg":
        from psycopg2.extras import execute_values
        cols = df.columns
        rows = [tuple(r[c] for c in cols) for r in df.toLocalIterator()]
        with pg_connection(cfg) as conn, conn.cursor() as cur:
            execute_values(cur, f'INSERT INTO {table} ({", ".join(cols)}) VALUES %s', rows, page_size=2000)
        return len(rows)
    p = pg_params(cfg)
    (df.repartition(num_partitions)
       .write.format("jdbc")
       .option("url", jdbc_url(cfg))
       .option("dbtable", table)
       .option("user", p["user"])
       .option("password", p["password"])
       .option("driver", "org.postgresql.Driver")
       .option("batchsize", 5000)
       .mode("append")
       .save())
    return -1


def build_spark(app_name: str):
    from pyspark.sql import SparkSession
    builder = SparkSession.builder.appName(app_name)
    if os.environ.get("FRAUD_SPARK_MASTER"):
        builder = builder.master(os.environ["FRAUD_SPARK_MASTER"]) \
                         .config("spark.sql.shuffle.partitions", "4") \
                         .config("spark.sql.session.timeZone", "UTC")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def hdfs_usage(spark, path: str) -> Dict[str, int]:
    """Nombre de fichiers et volume (octets) d'un répertoire du Data Lake."""
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(hpath):
        return {"files": 0, "bytes": 0}
    summary = fs.getContentSummary(hpath)
    return {"files": int(summary.getFileCount()), "bytes": int(summary.getLength())}


def write_json(path: str, obj: Any) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=2, ensure_ascii=False, default=str)


def record_run(cfg, job: str, metrics: Dict[str, Any]) -> None:
    """Journalise une exécution : fichier JSON + collection pipeline_runs."""
    doc = {"_id": f"{job}", "job": job, "finished_at": _dt.datetime.now(_dt.timezone.utc), **metrics}
    write_json(os.path.join(output_dir(cfg, "logs"), f"{job}_summary.json"), doc)
    try:
        upsert_documents(get_mongo_db(cfg)["pipeline_runs"], [doc])
    except Exception as exc:
        get_logger("common").warning("Journalisation MongoDB impossible : %s", exc)


class Timer:
    def __init__(self):
        self.start = time.perf_counter()

    @property
    def elapsed(self) -> float:
        return round(time.perf_counter() - self.start, 2)
