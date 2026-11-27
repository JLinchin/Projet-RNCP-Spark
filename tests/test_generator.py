"""Tests du simulateur de transactions et de la validation côté producteur."""
from collections import Counter

import pytest

from transaction_generator import (TRANSACTION_TYPES, GeneratorConfig, TransactionSimulator,
                                   validate_transaction)


@pytest.fixture(scope="module")
def records():
    cfg = GeneratorConfig(n_transactions=6000, n_customers=600, n_merchants=80, n_agents=20, n_mule_rings=2,
                          mules_per_ring=4, victim_ratio=0.05, seed=7)
    return TransactionSimulator(cfg).generate()


def test_generation_reproductible():
    cfg = GeneratorConfig(n_transactions=800, n_customers=100, n_merchants=20, n_agents=5, seed=3)
    assert TransactionSimulator(cfg).generate() == TransactionSimulator(cfg).generate()


def test_schema_paysim(records):
    expected = {"transaction_id", "step", "timestamp", "type", "amount", "nameOrig", "oldbalanceOrg",
                "newbalanceOrig", "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud", "isFlaggedFraud"}
    assert all(set(r) == expected for r in records)
    assert all(r["type"] in TRANSACTION_TYPES for r in records)


def test_identifiants_uniques_et_ordre_chronologique(records):
    ids = [r["transaction_id"] for r in records]
    assert len(ids) == len(set(ids))
    stamps = [r["timestamp"] for r in records]
    assert stamps == sorted(stamps)


def test_toutes_les_transactions_sont_valides(records):
    assert all(validate_transaction(r) for r in records)


def test_taux_de_fraude_realiste(records):
    rate = sum(r["isFraud"] for r in records) / len(records)
    assert 0.003 < rate < 0.05
    fraud_types = Counter(r["type"] for r in records if r["isFraud"])
    assert set(fraud_types) <= {"TRANSFER", "CASH_OUT"}


def test_coherence_des_soldes_pour_les_debits(records):
    for r in records:
        if r["type"] in ("PAYMENT", "DEBIT") and r["oldbalanceOrg"] >= r["amount"]:
            assert r["newbalanceOrig"] == pytest.approx(r["oldbalanceOrg"] - r["amount"], abs=0.02)


def test_regle_isflaggedfraud(records):
    for r in records:
        assert r["isFlaggedFraud"] == int(r["type"] == "TRANSFER" and r["amount"] > 200_000)


def test_flux_contient_doublons_et_messages_defectueux():
    cfg = GeneratorConfig(n_transactions=3000, n_customers=300, n_merchants=40, n_agents=10,
                          malformed_ratio=0.05, duplicate_ratio=0.05, seed=11)
    sim = TransactionSimulator(cfg)
    clean = sim.generate()
    stream = list(sim.stream(clean))
    dicts = [x for x in stream if isinstance(x, dict)]
    assert len(stream) > len(clean)
    assert any(isinstance(x, str) for x in stream) or any(not validate_transaction(d) for d in dicts)
    ids = [d["transaction_id"] for d in dicts if d["transaction_id"].startswith("TX")]
    assert len(ids) > len(set(ids))


@pytest.mark.parametrize("patch", [
    {"amount": -5.0}, {"amount": 0}, {"amount": "100"}, {"type": "WIRE"},
    {"timestamp": "pas-une-date"}, {"nameDest": None}, {"transaction_id": ""},
])
def test_validation_rejette_les_anomalies(base_tx, patch):
    assert validate_transaction(dict(base_tx, **patch)) is False


def test_validation_accepte_une_transaction_correcte(base_tx):
    assert validate_transaction(base_tx) is True
