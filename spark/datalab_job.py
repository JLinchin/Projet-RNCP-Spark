"""
PARTIE 2 - Pipeline HDFS -> Data Lab (MongoDB) et référentiel relationnel (PostgreSQL)

Étapes :
  1. Audit qualité de la zone "raw" (complétude, unicité, valeurs aberrantes)
  2. Compaction raw -> curated : fusion des petits fichiers produits par le
     streaming, tri par date, Parquet/Snappy partitionné par date
  3. Modélisation graphe : comptes = noeuds, flux agrégés entre deux comptes =
     arêtes, écrits dans MongoDB (graph_nodes, graph_edges)
  4. Chargement du référentiel relationnel normalisé (accounts, transactions)
"""
from __future__ import annotations

import json
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import (Timer, build_spark, get_logger, get_mongo_db, hdfs_usage,
                    lake_path, load_config, output_dir, pg_connection,
                    record_run, upsert_documents, write_json, write_mongo_df,
                    write_postgres_df)

log = get_logger("datalab")

CURATED_COLUMNS = ["transaction_id", "step", "event_time", "type", "amount", "nameOrig", "oldbalanceOrg",
                   "newbalanceOrig", "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud",
                   "isFlaggedFraud", "event_hour", "kafka_partition", "kafka_offset", "ingest_ts", "event_date"]


def data_quality_report(raw: DataFrame, expected_rows: int | None) -> dict:
    total = raw.count()
    agg = raw.agg(
        F.countDistinct("transaction_id").alias("distinct_ids"),
        F.sum(F.when(F.col("amount") <= 0, 1).otherwise(0)).alias("non_positive_amounts"),
        F.sum(F.when(F.col("event_time").isNull(), 1).otherwise(0)).alias("null_event_time"),
        F.sum(F.when(F.col("nameOrig").isNull() | F.col("nameDest").isNull(), 1).otherwise(0)).alias("null_accounts"),
        F.sum("isFraud").alias("fraud_rows"),
        F.min("event_time").alias("min_event_time"),
        F.max("event_time").alias("max_event_time"),
        F.sum(F.when((F.col("type") != "CASH_IN") &
                     (F.abs(F.col("oldbalanceOrg") - F.col("amount") - F.col("newbalanceOrig")) > 0.01), 1)
               .otherwise(0)).alias("orig_balance_inconsistencies"),
    ).first().asDict()
    report = {"_id": "raw_transactions", "rows": total, **agg,
              "duplicate_ids": total - agg["distinct_ids"],
              "fraud_rate_pct": round(100.0 * (agg["fraud_rows"] or 0) / max(total, 1), 3)}
    if expected_rows:
        report["expected_rows"] = expected_rows
        report["completeness_pct"] = round(100.0 * total / expected_rows, 3)
    return report


def compact_to_curated(raw: DataFrame, curated_path: str) -> DataFrame:
    (raw.select(*CURATED_COLUMNS)
        .repartition("event_date")
        .sortWithinPartitions("event_time")
        .write.mode("overwrite")
        .partitionBy("event_date")
        .parquet(curated_path))
    return raw.sparkSession.read.parquet(curated_path)


def build_edges(tx: DataFrame) -> DataFrame:
    """Une arête = l'ensemble des opérations d'un compte A vers un compte B."""
    return (tx.groupBy(F.col("nameOrig").alias("source"), F.col("nameDest").alias("target"))
              .agg(F.count("*").alias("tx_count"),
                   F.round(F.sum("amount"), 2).alias("total_amount"),
                   F.round(F.max("amount"), 2).alias("max_amount"),
                   F.sum(F.when(F.col("type") == "TRANSFER", 1).otherwise(0)).alias("transfer_count"),
                   F.sum(F.when(F.col("type") == "CASH_OUT", 1).otherwise(0)).alias("cash_out_count"),
                   F.sum("isFraud").alias("fraud_count"),
                   F.sort_array(F.collect_set("type")).alias("types"),
                   F.min("event_time").alias("first_seen"),
                   F.max("event_time").alias("last_seen"))
              .withColumn("_id", F.concat_ws("->", "source", "target"))
              .withColumn("suspect_subgraph", F.col("fraud_count") > 0))


def build_nodes(tx: DataFrame, edges: DataFrame, min_in_degree_hub: int) -> DataFrame:
    out_stats = tx.groupBy(F.col("nameOrig").alias("account_id")).agg(
        F.count("*").alias("tx_out"), F.round(F.sum("amount"), 2).alias("amount_out"),
        F.countDistinct("nameDest").alias("out_degree"), F.sum("isFraud").alias("fraud_out"),
        F.min("event_time").alias("first_out"), F.max("event_time").alias("last_out"))
    in_stats = tx.groupBy(F.col("nameDest").alias("account_id")).agg(
        F.count("*").alias("tx_in"), F.round(F.sum("amount"), 2).alias("amount_in"),
        F.countDistinct("nameOrig").alias("in_degree"), F.sum("isFraud").alias("fraud_in"),
        F.countDistinct(F.when(F.col("type") == "TRANSFER", F.col("nameOrig"))).alias("transfer_in_degree"),
        F.min("event_time").alias("first_in"), F.max("event_time").alias("last_in"))
    suspect_nodes = (edges.filter("suspect_subgraph")
                          .select(F.explode(F.array("source", "target")).alias("account_id"))
                          .distinct().withColumn("suspect_subgraph", F.lit(True)))
    nodes = (out_stats.join(in_stats, "account_id", "full_outer")
                      .join(suspect_nodes, "account_id", "left")
                      .na.fill(0, ["tx_out", "tx_in", "out_degree", "in_degree", "fraud_out", "fraud_in",
                                   "transfer_in_degree"])
                      .na.fill(0.0, ["amount_out", "amount_in"])
                      .na.fill(False, ["suspect_subgraph"]))
    return (nodes
            .withColumn("account_type", F.when(F.col("account_id").startswith("M"), "MERCHANT").otherwise("CUSTOMER"))
            .withColumn("fraud_tx", F.col("fraud_out") + F.col("fraud_in"))
            .withColumn("first_seen", F.least("first_out", "first_in"))
            .withColumn("last_seen", F.greatest("last_out", "last_in"))
            .withColumn("structural_hub", (F.col("transfer_in_degree") >= min_in_degree_hub) &
                        (F.col("amount_out") >= 0.5 * F.col("amount_in")) &
                        (F.col("account_type") == "CUSTOMER"))
            .withColumn("_id", F.col("account_id"))
            .drop("first_out", "last_out", "first_in", "last_in"))


def load_relational(cfg, cur: DataFrame, nodes: DataFrame) -> dict:
    timer = Timer()
    with pg_connection(cfg) as conn, conn.cursor() as c:
        c.execute("TRUNCATE fraud_alerts, fraud_predictions, ml_models, transactions, accounts "
                  "RESTART IDENTITY CASCADE")
    accounts = nodes.select("account_id", "account_type", "first_seen", "last_seen")
    write_postgres_df(accounts, cfg, "accounts", num_partitions=2)
    transactions = cur.select(
        "transaction_id", "step", "event_time", F.col("type").alias("type_code"), "amount",
        F.col("nameOrig").alias("orig_account_id"), F.col("nameDest").alias("dest_account_id"),
        F.col("oldbalanceOrg").alias("old_balance_orig"), F.col("newbalanceOrig").alias("new_balance_orig"),
        F.col("oldbalanceDest").alias("old_balance_dest"), F.col("newbalanceDest").alias("new_balance_dest"),
        (F.col("isFraud") == 1).alias("is_fraud"), (F.col("isFlaggedFraud") == 1).alias("is_flagged_fraud"),
        "kafka_partition", "kafka_offset", F.col("ingest_ts").alias("ingested_at"))
    write_postgres_df(transactions, cfg, "transactions", num_partitions=4)
    with pg_connection(cfg) as conn, conn.cursor() as c:
        c.execute("ANALYZE accounts; ANALYZE transactions;")
        c.execute("SELECT (SELECT COUNT(*) FROM accounts), (SELECT COUNT(*) FROM transactions)")
        n_acc, n_tx = c.fetchone()
    return {"accounts": n_acc, "transactions": n_tx, "load_seconds": timer.elapsed,
            "rows_per_s": round(n_tx / max(timer.elapsed, 1e-6), 1)}


def main() -> None:
    cfg = load_config()
    timer = Timer()
    spark = build_spark("Partie2-DataLab-Graphe-Relationnel")
    raw_path, curated_path = lake_path(cfg, "raw_path"), lake_path(cfg, "curated_path")

    raw = spark.read.parquet(raw_path)
    producer_stats_path = os.path.join(output_dir(cfg, "logs"), "producer_stats.json")
    expected = None
    if os.path.exists(producer_stats_path):
        with open(producer_stats_path, encoding="utf-8") as fh:
            expected = json.load(fh).get("clean_transactions")
    quality = data_quality_report(raw, expected)
    log.info("Qualité zone raw : %s", quality)
    upsert_documents(get_mongo_db(cfg)["data_quality"], [quality])

    raw_usage = hdfs_usage(spark, raw_path)
    t = Timer()
    cur = compact_to_curated(raw, curated_path).cache()
    n_cur = cur.count()
    curated_usage = hdfs_usage(spark, curated_path)
    log.info("Compaction : %s fichiers / %.1f Mo -> %s fichiers / %.1f Mo (%d lignes, %.1fs)",
             raw_usage["files"], raw_usage["bytes"] / 1e6, curated_usage["files"], curated_usage["bytes"] / 1e6,
             n_cur, t.elapsed)

    min_hub = cfg.getint("graph", "min_in_degree_hub")
    edges = build_edges(cur).cache()
    nodes = build_nodes(cur, edges, min_hub).cache()
    n_edges, n_nodes = edges.count(), nodes.count()
    t = Timer()
    write_mongo_df(nodes, cfg, "graph_nodes")
    write_mongo_df(edges, cfg, "graph_edges")
    mongo_seconds = t.elapsed
    log.info("Graphe écrit dans MongoDB : %d noeuds, %d arêtes (%.1fs)", n_nodes, n_edges, mongo_seconds)

    relational = load_relational(cfg, cur, nodes)
    log.info("Référentiel PostgreSQL chargé : %s", relational)

    summary = {
        "duration_s": timer.elapsed,
        "quality": {k: v for k, v in quality.items() if k != "_id"},
        "raw_usage": raw_usage, "curated_usage": curated_usage, "curated_rows": n_cur,
        "graph": {"nodes": n_nodes, "edges": n_edges,
                  "suspect_edges": edges.filter("suspect_subgraph").count(),
                  "structural_hubs": nodes.filter("structural_hub").count(),
                  "mongo_write_seconds": mongo_seconds},
        "postgres": relational,
    }
    write_json(os.path.join(output_dir(cfg, "logs"), "data_quality.json"), quality)
    record_run(cfg, "partie2_datalab", summary)
    spark.stop()


if __name__ == "__main__":
    main()
