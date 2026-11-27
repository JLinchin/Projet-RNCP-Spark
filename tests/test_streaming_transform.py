"""Tests du nettoyage / typage appliqué au flux Kafka (fonctions du job de streaming)."""
import json

import pytest

pytestmark = pytest.mark.spark


def _source(spark, payloads):
    from pyspark.sql import functions as F
    rows = [(p if isinstance(p, str) else json.dumps(p),) for p in payloads]
    return (spark.createDataFrame(rows, ["json"])
            .withColumn("kafka_ts", F.current_timestamp())
            .withColumn("kafka_topic", F.lit("transactions"))
            .withColumn("kafka_partition", F.lit(0))
            .withColumn("kafka_offset", F.lit(1).cast("long")))


def test_transaction_valide_typee(spark, base_tx):
    from streaming_job import parse_and_clean, valid_rows
    out = valid_rows(parse_and_clean(_source(spark, [base_tx]))).collect()
    assert len(out) == 1
    row = out[0]
    assert row["amount"] == 1000.0 and row["type"] == "TRANSFER"
    assert row["event_hour"] == 10 and str(row["event_date"]) == "2026-11-02"
    assert row["kafka_partition"] == 0


@pytest.mark.parametrize("patch,reason", [
    ({"amount": -10}, "montant_non_positif"),
    ({"amount": None}, "montant_manquant"),
    ({"type": "WIRE"}, "type_inconnu"),
    ({"timestamp": "32/13/2026"}, "horodatage_invalide"),
    ({"nameDest": None}, "compte_manquant"),
    ({"nameDest": "C1000000001"}, "emetteur_egal_destinataire"),
])
def test_motifs_de_rejet(spark, base_tx, patch, reason):
    from streaming_job import parse_and_clean, rejected_rows
    rows = rejected_rows(parse_and_clean(_source(spark, [dict(base_tx, **patch)]))).collect()
    assert [r["rejection_reason"] for r in rows] == [reason]


def test_json_invalide_mis_en_quarantaine(spark):
    from streaming_job import parse_and_clean, rejected_rows
    rows = rejected_rows(parse_and_clean(_source(spark, ['{"transaction_id": "TX1", "amou']))).collect()
    assert rows[0]["rejection_reason"] == "json_invalide_ou_id_manquant"


def test_normalisation_type_et_soldes(spark, base_tx):
    from streaming_job import parse_and_clean, valid_rows
    tx = dict(base_tx, type=" transfer ", oldbalanceDest=None)
    row = valid_rows(parse_and_clean(_source(spark, [tx]))).first()
    assert row["type"] == "TRANSFER" and row["oldbalanceDest"] == 0.0


def test_metriques_par_type(spark, base_tx):
    from streaming_job import parse_and_clean, type_metrics, valid_rows
    txs = [dict(base_tx, transaction_id=f"TX{i}", type=t, amount=a, isFraud=f)
           for i, (t, a, f) in enumerate([("TRANSFER", 100.0, 1), ("TRANSFER", 50.0, 0), ("PAYMENT", 10.0, 0)])]
    res = {r["type"]: r for r in type_metrics(valid_rows(parse_and_clean(_source(spark, txs)))).collect()}
    assert res["TRANSFER"]["tx_count"] == 2 and res["TRANSFER"]["total_amount"] == 150.0
    assert res["TRANSFER"]["fraud_amount"] == 100.0 and res["PAYMENT"]["fraud_count"] == 0
