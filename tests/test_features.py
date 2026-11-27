"""Tests du feature engineering : absence de fuite temporelle et motifs de risque."""
import datetime as dt

import pytest

pytestmark = pytest.mark.spark


def _frame(spark, rows):
    from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType,
                                   TimestampType)
    schema = StructType([StructField(n, t) for n, t in [
        ("transaction_id", StringType()), ("event_time", TimestampType()), ("type", StringType()),
        ("amount", DoubleType()), ("nameOrig", StringType()), ("oldbalanceOrg", DoubleType()),
        ("newbalanceOrig", DoubleType()), ("nameDest", StringType()), ("oldbalanceDest", DoubleType()),
        ("newbalanceDest", DoubleType()), ("isFraud", IntegerType()), ("isFlaggedFraud", IntegerType())]])
    return spark.createDataFrame(rows, schema)


T0 = dt.datetime(2026, 11, 2, 14, 0, 0)


def _tx(i, minutes, amount, orig="C1000000001", dest="C2000000002", old=10_000.0, new=None, typ="TRANSFER", fraud=0):
    new = max(0.0, old - amount) if new is None else new
    return (f"TX{i:04d}", T0 + dt.timedelta(minutes=minutes), typ, amount, orig, old, new, dest, 0.0, amount, fraud, 0)


@pytest.fixture
def featured(spark):
    from features import build_features
    rows = [_tx(1, 0, 100.0), _tx(2, 10, 200.0), _tx(3, 20, 300.0),
            _tx(4, 30, 6000.0, dest="C3000000003", old=6000.0, new=0.0, fraud=1),
            _tx(5, 31, 50.0, orig="C9000000009", dest="C3000000003"),
            _tx(6, 32, 50.0, orig="C8000000008", dest="C3000000003")]
    return {r["transaction_id"]: r for r in build_features(_frame(spark, rows)).collect()}


def test_moyenne_historique_exclut_la_transaction_courante(featured):
    assert featured["TX0001"]["orig_prev_tx_count"] == 0
    assert featured["TX0004"]["orig_prev_tx_count"] == 3
    assert featured["TX0004"]["orig_prev_mean_amount"] == pytest.approx(200.0)


def test_frequence_horaire(featured):
    assert featured["TX0004"]["orig_tx_last_1h"] == 4


def test_beneficiaire_collecteur(featured):
    assert featured["TX0006"]["dest_distinct_orig_24h"] == 3
    assert featured["TX0004"]["dest_distinct_orig_24h"] == 1


def test_solde_vide_et_nouveau_beneficiaire(featured):
    assert featured["TX0004"]["orig_drained"] == 1
    assert featured["TX0004"]["is_new_beneficiary"] == 1
    assert featured["TX0002"]["is_new_beneficiary"] == 0


def test_ecart_a_la_moyenne(featured):
    assert featured["TX0004"]["amount_to_mean_log_ratio"] > 3
    assert featured["TX0001"]["amount_to_mean_log_ratio"] == 0.0


def test_motifs_de_risque(spark):
    from features import add_risk_reasons, build_features
    rows = [_tx(1, 0, 100.0), _tx(2, 10, 120.0),
            _tx(3, 20, 9000.0, dest="C3000000003", old=9000.0, new=0.0, fraud=1)]
    out = {r["transaction_id"]: r for r in add_risk_reasons(build_features(_frame(spark, rows))).collect()}
    codes = out["TX0003"]["reason_codes"]
    assert {"SOLDE_VIDE", "MONTANT_INHABITUEL", "RAFALE", "NOUVEAU_BENEFICIAIRE", "TYPE_A_RISQUE"} <= set(codes)
    assert len(out["TX0003"]["reasons"]) == len(codes)
    assert out["TX0001"]["reasons"]
