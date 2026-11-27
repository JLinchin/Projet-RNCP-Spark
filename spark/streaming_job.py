"""
PARTIE 1 - Collecte et analyse de flux (Kafka -> Spark Structured Streaming -> HDFS)

Requêtes de streaming lancées en parallèle sur le topic Kafka `transactions` :
  1. datalake_raw      : transactions nettoyées, typées, dédupliquées -> Parquet
                         sur HDFS, partitionné par date (zone "raw" du Data Lake)
  2. quarantine        : enregistrements rejetés + motif du rejet -> JSON sur HDFS
  3. metrics_minute    : volume / montant / fraudes par fenêtre d'1 minute -> MongoDB
  4. metrics_by_type   : montant total et nombre d'opérations par type -> MongoDB

La progression de chaque micro-batch (débit, latence, nombre de lignes) est
enregistrée dans MongoDB (collection pipeline_metrics) : ce sont les
indicateurs de performance du pipeline.

Arrêt propre : quand le producteur a terminé (fichier output/.producer_done),
toutes les données disponibles sont traitées (processAllAvailable) puis les
requêtes sont arrêtées. Des délais de sécurité évitent tout blocage.
"""
from __future__ import annotations

import os
import time
from typing import Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)

from common import (Timer, build_spark, get_logger, get_mongo_db, lake_path,
                    load_config, output_dir, record_run, upsert_documents,
                    write_json)

log = get_logger("streaming")

VALID_TYPES = ["PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT"]

TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType()),
    StructField("step", IntegerType()),
    StructField("timestamp", StringType()),
    StructField("type", StringType()),
    StructField("amount", DoubleType()),
    StructField("nameOrig", StringType()),
    StructField("oldbalanceOrg", DoubleType()),
    StructField("newbalanceOrig", DoubleType()),
    StructField("nameDest", StringType()),
    StructField("oldbalanceDest", DoubleType()),
    StructField("newbalanceDest", DoubleType()),
    StructField("isFraud", IntegerType()),
    StructField("isFlaggedFraud", IntegerType()),
])

BALANCE_COLS = ["oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"]


def kafka_source(spark: SparkSession, cfg) -> DataFrame:
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", cfg.get("kafka", "bootstrap_servers"))
           .option("subscribe", cfg.get("kafka", "topic"))
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", cfg.getint("streaming", "max_offsets_per_trigger"))
           .load())
    return raw.select(
        F.col("value").cast("string").alias("json"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )


def parse_and_clean(source: DataFrame) -> DataFrame:
    """Parse le JSON, type, normalise et calcule le motif de rejet éventuel.

    Entrée : colonnes json (texte), kafka_ts, kafka_topic, kafka_partition, kafka_offset.
    Sortie : colonnes de la transaction + event_time, event_date, event_hour,
             ingest_ts, lignage Kafka et `rejection_reason` (NULL si valide)."""
    df = source.withColumn("t", F.from_json("json", TRANSACTION_SCHEMA)).select("json", "kafka_ts", "kafka_topic",
                                                                               "kafka_partition", "kafka_offset", "t.*")
    df = (df
          .withColumn("transaction_id", F.trim("transaction_id"))
          .withColumn("type", F.upper(F.trim("type")))
          .withColumn("nameOrig", F.trim("nameOrig"))
          .withColumn("nameDest", F.trim("nameDest"))
          .withColumn("event_time", F.to_timestamp("timestamp"))
          .withColumn("amount", F.round("amount", 2)))
    for c in BALANCE_COLS:
        df = df.withColumn(c, F.round(F.coalesce(F.col(c), F.lit(0.0)), 2))
    df = (df.withColumn("isFraud", F.coalesce("isFraud", F.lit(0)))
            .withColumn("isFlaggedFraud", F.coalesce("isFlaggedFraud", F.lit(0))))

    reason = (F.when(F.col("transaction_id").isNull() | (F.col("transaction_id") == ""), "json_invalide_ou_id_manquant")
               .when(F.col("event_time").isNull(), "horodatage_invalide")
               .when(F.col("amount").isNull(), "montant_manquant")
               .when(F.col("amount") <= 0, "montant_non_positif")
               .when(~F.col("type").isin(VALID_TYPES) | F.col("type").isNull(), "type_inconnu")
               .when(F.col("nameOrig").isNull() | F.col("nameDest").isNull(), "compte_manquant")
               .when(F.col("nameOrig") == F.col("nameDest"), "emetteur_egal_destinataire"))
    return (df.withColumn("rejection_reason", reason)
              .withColumn("step", F.coalesce("step", F.lit(0)))
              .withColumn("event_date", F.to_date("event_time"))
              .withColumn("event_hour", F.hour("event_time"))
              .withColumn("ingest_ts", F.current_timestamp()))


def valid_rows(clean: DataFrame) -> DataFrame:
    return (clean.filter(F.col("rejection_reason").isNull())
                 .drop("json", "rejection_reason", "timestamp"))


def rejected_rows(clean: DataFrame) -> DataFrame:
    return clean.filter(F.col("rejection_reason").isNotNull()).select(
        "json", "rejection_reason", "transaction_id", "kafka_ts", "kafka_partition", "kafka_offset", "ingest_ts")


def deduplicated(valid: DataFrame, watermark: str) -> DataFrame:
    """Suppression des rejeux (sémantique at-least-once de Kafka) par identifiant.

    L'horodatage fait partie de la clé : l'état de déduplication est purgé dès
    que le watermark le dépasse (mémoire bornée). Un rejeu porte le même
    identifiant ET le même horodatage que l'original."""
    return valid.withWatermark("event_time", watermark).dropDuplicates(["transaction_id", "event_time"])


def minute_metrics(dedup: DataFrame, window: str) -> DataFrame:
    return (dedup.groupBy(F.window("event_time", window))
                 .agg(F.count("*").alias("tx_count"),
                      F.round(F.sum("amount"), 2).alias("total_amount"),
                      F.round(F.avg("amount"), 2).alias("avg_amount"),
                      F.max("amount").alias("max_amount"),
                      F.sum("isFraud").alias("fraud_count"),
                      F.sum(F.when(F.col("type").isin("TRANSFER", "CASH_OUT"), 1).otherwise(0)).alias("risky_type_count")))


def type_metrics(dedup: DataFrame) -> DataFrame:
    return (dedup.groupBy("type")
                 .agg(F.count("*").alias("tx_count"),
                      F.round(F.sum("amount"), 2).alias("total_amount"),
                      F.round(F.avg("amount"), 2).alias("avg_amount"),
                      F.sum("isFraud").alias("fraud_count"),
                      F.round(F.sum(F.when(F.col("isFraud") == 1, F.col("amount")).otherwise(0.0)), 2).alias("fraud_amount")))


class MongoSinks:
    """Fonctions foreachBatch (exécutées sur le driver) écrivant dans MongoDB."""

    def __init__(self, cfg):
        self.cfg = cfg

    def minute(self, batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                               "tx_count", "total_amount", "avg_amount", "max_amount", "fraud_count",
                               "risky_type_count").collect()
        if not rows:
            return
        docs = []
        for r in rows:
            d = r.asDict()
            d["_id"] = d["window_start"].strftime("%Y-%m-%dT%H:%M")
            d["batch_id"] = batch_id
            docs.append(d)
        upsert_documents(get_mongo_db(self.cfg)["stream_metrics_minute"], docs)

    def by_type(self, batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.collect()
        docs = [dict(r.asDict(), _id=r["type"], batch_id=batch_id, updated_at=time.time()) for r in rows]
        if docs:
            upsert_documents(get_mongo_db(self.cfg)["stream_metrics_by_type"], docs)


def start_queries(clean: DataFrame, cfg, sinks: MongoSinks, raw_path: str, quarantine_path: str,
                  checkpoint_root: str, trigger: str) -> Dict[str, object]:
    wm = cfg.get("streaming", "watermark")
    win = cfg.get("streaming", "window")
    dedup = deduplicated(valid_rows(clean), wm)
    queries = {}
    queries["datalake_raw"] = (dedup.writeStream.queryName("datalake_raw")
                               .format("parquet").option("path", raw_path)
                               .option("checkpointLocation", f"{checkpoint_root}/datalake_raw")
                               .partitionBy("event_date").outputMode("append")
                               .trigger(processingTime=trigger).start())
    queries["quarantine"] = (rejected_rows(clean).writeStream.queryName("quarantine")
                             .format("json").option("path", quarantine_path)
                             .option("checkpointLocation", f"{checkpoint_root}/quarantine")
                             .outputMode("append").trigger(processingTime=trigger).start())
    queries["metrics_minute"] = (minute_metrics(dedup, win).writeStream.queryName("metrics_minute")
                                 .foreachBatch(sinks.minute).outputMode("update")
                                 .option("checkpointLocation", f"{checkpoint_root}/metrics_minute")
                                 .trigger(processingTime=trigger).start())
    queries["metrics_by_type"] = (type_metrics(dedup).writeStream.queryName("metrics_by_type")
                                  .foreachBatch(sinks.by_type).outputMode("complete")
                                  .option("checkpointLocation", f"{checkpoint_root}/metrics_by_type")
                                  .trigger(processingTime=trigger).start())
    return queries


class ProgressTracker:
    """Collecte les rapports de progression (un par micro-batch et par requête)."""

    def __init__(self):
        self.seen = set()
        self.records: List[dict] = []
        self.rows_by_query: Dict[str, int] = {}
        self.last_data_ts = None

    def poll(self, queries: Dict[str, object]) -> List[dict]:
        new = []
        for name, q in queries.items():
            for p in q.recentProgress:
                key = (name, p["batchId"])
                if key in self.seen:
                    continue
                self.seen.add(key)
                rows = int(p.get("numInputRows", 0))
                self.rows_by_query[name] = self.rows_by_query.get(name, 0) + rows
                if rows > 0 and name == "datalake_raw":
                    self.last_data_ts = time.time()
                durations = p.get("durationMs", {}) or {}
                rec = {
                    "_id": f"{name}-{p['batchId']}", "query": name, "batch_id": p["batchId"],
                    "timestamp": p.get("timestamp"), "num_input_rows": rows,
                    "input_rows_per_s": round(float(p.get("inputRowsPerSecond") or 0.0), 1),
                    "processed_rows_per_s": round(float(p.get("processedRowsPerSecond") or 0.0), 1),
                    "trigger_duration_ms": durations.get("triggerExecution"),
                    "add_batch_ms": durations.get("addBatch"),
                    "state_rows": sum(int(s.get("numRowsTotal", 0)) for s in p.get("stateOperators", []) or []),
                    "dropped_by_watermark": sum(int(s.get("numRowsDroppedByWatermark", 0))
                                                for s in p.get("stateOperators", []) or []),
                }
                new.append(rec)
                self.records.append(rec)
        return new

    def summary(self) -> dict:
        lake = [r for r in self.records if r["query"] == "datalake_raw" and r["num_input_rows"] > 0]
        durations = sorted(r["trigger_duration_ms"] for r in lake if r["trigger_duration_ms"] is not None)

        def pct(values, q):
            return values[min(len(values) - 1, int(q * len(values)))] if values else None
        return {
            "rows_by_query": self.rows_by_query,
            "non_empty_batches_datalake": len(lake),
            "avg_processed_rows_per_s": round(sum(r["processed_rows_per_s"] for r in lake) / len(lake), 1) if lake else 0,
            "max_processed_rows_per_s": max((r["processed_rows_per_s"] for r in lake), default=0),
            "batch_latency_ms_p50": pct(durations, 0.5),
            "batch_latency_ms_p95": pct(durations, 0.95),
            "rows_dropped_by_watermark": sum(r.get("dropped_by_watermark", 0) for r in lake),
        }


def run_until_done(queries: Dict[str, object], tracker: ProgressTracker, cfg, done_marker: str) -> str:
    db = get_mongo_db(cfg)
    idle_timeout = cfg.getint("streaming", "idle_timeout_seconds")
    max_duration = cfg.getint("streaming", "max_duration_seconds")
    started = time.time()
    while True:
        time.sleep(5)
        for name, q in queries.items():
            if q.exception() is not None:
                raise RuntimeError(f"La requête {name} a échoué : {q.exception()}")
        new = tracker.poll(queries)
        if new:
            upsert_documents(db["pipeline_metrics"], new)
            lake = [r for r in new if r["query"] == "datalake_raw" and r["num_input_rows"]]
            if lake:
                last = lake[-1]
                log.info("[datalake_raw] batch %s : %d lignes, %.0f lignes/s, %s ms | total %d",
                         last["batch_id"], last["num_input_rows"], last["processed_rows_per_s"],
                         last["trigger_duration_ms"], tracker.rows_by_query.get("datalake_raw", 0))
        if os.path.exists(done_marker):
            log.info("Fin du producteur détectée : traitement des dernières données disponibles...")
            for q in queries.values():
                q.processAllAvailable()
            final = tracker.poll(queries)
            if final:
                upsert_documents(db["pipeline_metrics"], final)
            return "producer_done"
        if tracker.last_data_ts and time.time() - tracker.last_data_ts > idle_timeout:
            return "idle_timeout"
        if time.time() - started > max_duration:
            return "max_duration"


def main() -> None:
    cfg = load_config()
    timer = Timer()
    spark = build_spark("Partie1-StreamingKafkaHDFS")
    raw_path = lake_path(cfg, "raw_path")
    quarantine_path = lake_path(cfg, "quarantine_path")
    checkpoint_root = lake_path(cfg, "checkpoint_path") + "/streaming"
    trigger = f"{cfg.getint('streaming', 'trigger_seconds')} seconds"

    out = output_dir(cfg)
    done_marker = os.path.join(out, ".producer_done")
    ready_marker = os.path.join(out, ".streaming_ready")

    source = kafka_source(spark, cfg) if not os.environ.get("FRAUD_STREAM_SOURCE_DIR") else \
        spark.readStream.option("maxFilesPerTrigger", 1).text(os.environ["FRAUD_STREAM_SOURCE_DIR"]).select(
            F.col("value").alias("json"), F.current_timestamp().alias("kafka_ts"), F.lit("file").alias("kafka_topic"),
            F.lit(0).alias("kafka_partition"), F.lit(0).cast("long").alias("kafka_offset"))

    clean = parse_and_clean(source)
    tracker = ProgressTracker()
    queries = start_queries(clean, cfg, MongoSinks(cfg), raw_path, quarantine_path, checkpoint_root, trigger)
    log.info("%d requêtes de streaming démarrées : %s", len(queries), ", ".join(queries))
    with open(ready_marker, "w") as fh:
        fh.write(str(time.time()))

    reason = run_until_done(queries, tracker, cfg, done_marker)
    for q in queries.values():
        q.stop()

    summary = tracker.summary()
    summary.update({"stop_reason": reason, "duration_s": timer.elapsed, "raw_path": raw_path,
                    "quarantine_path": quarantine_path})
    log.info("Streaming terminé (%s) : %s", reason, summary)
    write_json(os.path.join(output_dir(cfg, "logs"), "streaming_progress.json"), tracker.records)
    record_run(cfg, "partie1_streaming", summary)
    spark.stop()


if __name__ == "__main__":
    main()
