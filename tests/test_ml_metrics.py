"""Tests des métriques d'évaluation implémentées pour la Partie 3."""
import numpy as np
import pytest

pytest.importorskip("pyspark")


def test_auc_parfaite_et_aleatoire():
    from ml_job import curve_metrics
    y = np.array([0, 0, 1, 1])
    assert curve_metrics(y, np.array([0.1, 0.2, 0.8, 0.9]))["auc_roc"] == pytest.approx(1.0)
    assert curve_metrics(y, np.array([0.9, 0.8, 0.2, 0.1]))["auc_roc"] == pytest.approx(0.0)
    assert curve_metrics(y, np.array([0.5, 0.5, 0.5, 0.5]))["auc_roc"] == pytest.approx(0.5)


def test_auc_valeur_connue():
    from ml_job import curve_metrics
    y = np.array([0, 1, 0, 1])
    s = np.array([0.1, 0.35, 0.4, 0.8])
    assert curve_metrics(y, s)["auc_roc"] == pytest.approx(0.75)


def test_matrice_de_confusion_et_rappel():
    from ml_job import classification_metrics
    y = np.array([1, 1, 1, 0, 0, 0, 0, 0])
    s = np.array([0.9, 0.7, 0.2, 0.6, 0.1, 0.1, 0.1, 0.1])
    m = classification_metrics(y, s, 0.5)
    assert (m["tp"], m["fn"], m["fp"], m["tn"]) == (2, 1, 1, 4)
    assert m["recall"] == pytest.approx(2 / 3, abs=1e-3)
    assert m["precision"] == pytest.approx(2 / 3, abs=1e-3)


def test_seuil_f2_favorise_le_rappel():
    from ml_job import best_threshold, classification_metrics
    y = np.array([1, 1, 1, 0, 0, 0, 0, 0, 0, 0])
    s = np.array([0.95, 0.6, 0.3, 0.5, 0.2, 0.1, 0.1, 0.1, 0.05, 0.05])
    th = best_threshold(y, s, beta=2.0)
    assert classification_metrics(y, s, th)["recall"] >= classification_metrics(y, s, 0.5)["recall"]
