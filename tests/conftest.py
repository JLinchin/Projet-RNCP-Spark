import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for sub in ("spark", "producer", "genai", "gephi", "scripts", "api"):
    sys.path.insert(0, os.path.join(ROOT, sub))
os.environ.setdefault("PROJECT_HOME", ROOT)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.appName("tests-unitaires").master("local[2]")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.driver.host", "127.0.0.1")
               .config("spark.driver.bindAddress", "127.0.0.1")
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def base_tx():
    """Transaction valide de référence (format du flux Kafka)."""
    return {"transaction_id": "TX00000001", "step": 1, "timestamp": "2026-11-02T10:00:00Z", "type": "TRANSFER",
            "amount": 1000.0, "nameOrig": "C1000000001", "oldbalanceOrg": 5000.0, "newbalanceOrig": 4000.0,
            "nameDest": "C2000000002", "oldbalanceDest": 100.0, "newbalanceDest": 1100.0, "isFraud": 0,
            "isFlaggedFraud": 0}
