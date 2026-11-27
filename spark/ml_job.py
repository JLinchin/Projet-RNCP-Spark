"""
PARTIE 3 - Modélisation IA : prédiction de la fraude (isFraud) avec Spark MLlib

  * Feature engineering (spark/features.py) : écart à la moyenne du compte,
    fréquence horaire, vélocité, profil du bénéficiaire, incohérences de solde...
  * Découpage TEMPOREL : apprentissage sur le passé, test sur la période la plus
    récente (situation réelle de production) ; validation interne aléatoire.
  * Déséquilibre de classes (~1 % de fraude) : pondération des classes.
  * Comparaison Régression Logistique vs Random Forest (petite grille
    d'hyperparamètres, sélection sur l'AUC-PR de validation).
  * Seuil de décision optimisé sur F2 (le rappel compte double).
  * Évaluation : AUC-ROC, AUC-PR, matrice de confusion, rappel, précision, F1/F2,
    coût d'entraînement (indicateur d'éco-responsabilité).
  * Publication : modèles sur HDFS, métriques dans MongoDB, prédictions et
    alertes dans PostgreSQL + MongoDB (entrée de l'agent IA, Partie 4).
"""
from __future__ import annotations

import datetime as dt
import json
import os
from typing import Dict, List, Tuple

import numpy as np
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import (Timer, build_spark, get_logger, get_mongo_db, lake_path,
                    load_config, output_dir, pg_connection, record_run,
                    upsert_documents, write_json, write_mongo_df,
                    write_postgres_df)
from features import NUMERIC_FEATURES, add_risk_reasons, build_features

log = get_logger("ml")


def lr_pipeline(reg_param: float) -> Pipeline:
    return Pipeline(stages=[
        StringIndexer(inputCol="type", outputCol="type_idx", handleInvalid="keep", stringOrderType="alphabetAsc"),
        OneHotEncoder(inputCols=["type_idx"], outputCols=["type_ohe"]),
        VectorAssembler(inputCols=NUMERIC_FEATURES + ["type_ohe"], outputCol="raw_features", handleInvalid="keep"),
        StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True),
        LogisticRegression(featuresCol="features", labelCol="label", weightCol="class_weight",
                           regParam=reg_param, elasticNetParam=0.0, maxIter=200),
    ])


def rf_pipeline(num_trees: int, max_depth: int, seed: int) -> Pipeline:
    return Pipeline(stages=[
        StringIndexer(inputCol="type", outputCol="type_idx", handleInvalid="keep", stringOrderType="alphabetAsc"),
        VectorAssembler(inputCols=NUMERIC_FEATURES + ["type_idx"], outputCol="features", handleInvalid="keep"),
        RandomForestClassifier(featuresCol="features", labelCol="label", weightCol="class_weight",
                               numTrees=num_trees, maxDepth=max_depth, subsamplingRate=0.8,
                               featureSubsetStrategy="sqrt", minInstancesPerNode=2, seed=seed),
    ])


def with_scores(model: PipelineModel, df: DataFrame) -> DataFrame:
    return model.transform(df).withColumn("score", vector_to_array("probability")[1])


def curve_metrics(labels: np.ndarray, scores: np.ndarray) -> Dict[str, object]:
    """Courbes ROC / précision-rappel et aires (calcul exact, sans scikit-learn)."""
    order = np.argsort(-scores, kind="mergesort")
    s, y = scores[order], labels[order]
    distinct = np.where(np.diff(s))[0]
    idx = np.r_[distinct, y.size - 1]
    tps = np.cumsum(y)[idx]
    fps = (1 + idx) - tps
    pos, neg = max(y.sum(), 1), max(y.size - y.sum(), 1)
    tpr, fpr = np.r_[0, tps / pos], np.r_[0, fps / neg]
    precision = tps / (tps + fps)
    recall = tps / pos
    auc_roc = float(np.sum(np.diff(fpr) * (tpr[1:] + tpr[:-1]) / 2.0))
    ap = float(np.sum(np.diff(np.r_[0, recall]) * precision))
    return {"auc_roc": auc_roc, "auc_pr": ap, "thresholds": s[idx], "precision": precision, "recall": recall,
            "fpr": fpr, "tpr": tpr}


def best_threshold(labels: np.ndarray, scores: np.ndarray, beta: float = 2.0) -> float:
    c = curve_metrics(labels, scores)
    p, r = c["precision"], c["recall"]
    fbeta = (1 + beta ** 2) * p * r / np.maximum(beta ** 2 * p + r, 1e-12)
    return float(c["thresholds"][int(np.argmax(fbeta))])


def classification_metrics(labels: np.ndarray, scores: np.ndarray, threshold: float) -> Dict[str, float]:
    pred = (scores >= threshold).astype(int)
    tp = int(((pred == 1) & (labels == 1)).sum())
    fp = int(((pred == 1) & (labels == 0)).sum())
    fn = int(((pred == 0) & (labels == 1)).sum())
    tn = int(((pred == 0) & (labels == 0)).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    f2 = 5 * precision * recall / (4 * precision + recall) if precision + recall else 0.0
    return {"threshold": round(threshold, 5), "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision": round(precision, 4), "recall": round(recall, 4), "f1": round(f1, 4), "f2": round(f2, 4),
            "accuracy": round((tp + tn) / max(labels.size, 1), 4),
            "false_positive_rate": round(fp / max(fp + tn, 1), 5)}


def to_numpy(scored: DataFrame) -> Tuple[np.ndarray, np.ndarray]:
    pdf = scored.select("label", "score").toPandas()
    return pdf["label"].to_numpy(dtype=int), pdf["score"].to_numpy(dtype=float)


def plot_results(results: Dict[str, dict], curves: Dict[str, dict], importances: Dict[str, List], out: str) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    colors = {"logistic_regression": "#2563eb", "random_forest": "#16a34a"}
    labels = {"logistic_regression": "Régression logistique", "random_forest": "Random Forest"}

    fig, axes = plt.subplots(1, 2, figsize=(12, 5))
    for name, c in curves.items():
        axes[0].plot(c["fpr"], c["tpr"], color=colors[name], lw=2,
                     label=f"{labels[name]} (AUC = {c['auc_roc']:.3f})")
        axes[1].plot(c["recall"], c["precision"], color=colors[name], lw=2,
                     label=f"{labels[name]} (AUC-PR = {c['auc_pr']:.3f})")
    axes[0].plot([0, 1], [0, 1], ls="--", color="#9ca3af", lw=1)
    axes[0].set(title="Courbe ROC (jeu de test temporel)", xlabel="Taux de faux positifs", ylabel="Taux de vrais positifs (rappel)")
    axes[1].set(title="Courbe précision-rappel (jeu de test)", xlabel="Rappel", ylabel="Précision", ylim=(0, 1.02))
    for ax in axes:
        ax.grid(alpha=0.3)
        ax.legend(loc="lower right" if ax is axes[0] else "lower left")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "courbes_roc_pr.png"), dpi=130)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(10, 4.2))
    for ax, (name, res) in zip(axes, results.items()):
        m = res["test_tuned"]
        mat = np.array([[m["tn"], m["fp"]], [m["fn"], m["tp"]]])
        ax.imshow(mat, cmap="Blues")
        for i in range(2):
            for j in range(2):
                ax.text(j, i, f"{mat[i, j]:,}".replace(",", " "), ha="center", va="center", fontsize=13,
                        color="white" if mat[i, j] > mat.max() / 2 else "#111827")
        ax.set_xticks([0, 1], ["Prédit légitime", "Prédit fraude"])
        ax.set_yticks([0, 1], ["Réel légitime", "Réelle fraude"])
        ax.set_title(f"{labels[name]}\nseuil {m['threshold']:.3f} | rappel {m['recall']:.2%} | précision {m['precision']:.2%}",
                     fontsize=10)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "matrices_confusion.png"), dpi=130)
    plt.close(fig)

    for name, imp in importances.items():
        top = imp[:12][::-1]
        fig, ax = plt.subplots(figsize=(8, 5))
        ax.barh([t[0] for t in top], [t[1] for t in top], color=colors[name])
        ax.set_title(f"{labels[name]} : variables les plus influentes")
        ax.grid(axis="x", alpha=0.3)
        fig.tight_layout()
        fig.savefig(os.path.join(out, f"importance_{name}.png"), dpi=130)
        plt.close(fig)


def feature_importances(name: str, model: PipelineModel) -> List[Tuple[str, float]]:
    if name == "random_forest":
        names = NUMERIC_FEATURES + ["type"]
        values = model.stages[-1].featureImportances.toArray()
    else:
        type_labels = model.stages[0].labels
        names = NUMERIC_FEATURES + [f"type={t}" for t in type_labels]
        values = np.abs(model.stages[-1].coefficients.toArray())
        names = names[:len(values)]
    pairs = sorted(zip(names, (float(v) for v in values)), key=lambda kv: kv[1], reverse=True)
    return [(n, round(v, 5)) for n, v in pairs]


def register_models(cfg, results: Dict[str, dict], final_name: str, version: str) -> Dict[str, int]:
    ids = {}
    with pg_connection(cfg) as conn, conn.cursor() as c:
        c.execute("TRUNCATE fraud_alerts, fraud_predictions, ml_models RESTART IDENTITY CASCADE")
        for name, res in results.items():
            m = res["test_tuned"]
            c.execute(
                """INSERT INTO ml_models (model_name, version, algorithm, hyperparameters, decision_threshold,
                       auc_roc, auc_pr, recall, precision_, f1, training_seconds, model_uri, is_active)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING model_id""",
                (name, version, res["algorithm"], json.dumps(res["best_params"]), m["threshold"],
                 res["test_auc_roc"], res["test_auc_pr"], m["recall"], m["precision"], m["f1"],
                 res["training_seconds"], res["model_uri"], name == final_name))
            ids[name] = c.fetchone()[0]
    return ids


def main() -> None:
    cfg = load_config()
    seed = cfg.getint("general", "seed")
    timer = Timer()
    spark = build_spark("Partie3-ModelisationIA-MLlib")
    out = output_dir(cfg, "ml")

    tx = spark.read.parquet(lake_path(cfg, "curated_path"))
    feats = build_features(tx).cache()
    n_total = feats.count()

    cutoff = feats.approxQuantile("ts", [1 - cfg.getfloat("ml", "temporal_test_ratio")], 0.0005)[0]
    train_all = feats.filter(F.col("ts") < cutoff)
    test = feats.filter(F.col("ts") >= cutoff).cache()
    fit, val = train_all.randomSplit([1 - cfg.getfloat("ml", "validation_ratio"), cfg.getfloat("ml", "validation_ratio")],
                                     seed=seed)
    counts = {r["label"]: r["count"] for r in fit.groupBy("label").count().collect()}
    n_fit, n_pos = sum(counts.values()), counts.get(1.0, 1)
    w_pos, w_neg = n_fit / (2.0 * n_pos), n_fit / (2.0 * (n_fit - n_pos))
    fit = fit.withColumn("class_weight", F.when(F.col("label") == 1, w_pos).otherwise(w_neg)).cache()
    val = val.withColumn("class_weight", F.lit(1.0)).cache()
    test = test.withColumn("class_weight", F.lit(1.0))
    split_info = {"total": n_total, "fit": n_fit, "fit_fraud": int(n_pos), "validation": val.count(),
                  "test": test.count(), "test_fraud": int(test.filter("label = 1").count()),
                  "test_period_start": dt.datetime.fromtimestamp(cutoff, dt.timezone.utc).isoformat(),
                  "class_weight_fraud": round(w_pos, 2), "class_weight_legit": round(w_neg, 4)}
    log.info("Découpage : %s", split_info)

    grids = {
        "logistic_regression": [({"regParam": float(r)}, lr_pipeline(float(r)))
                                for r in cfg.get("ml", "lr_reg_params").split(",")],
        "random_forest": [({"numTrees": int(n), "maxDepth": int(d)}, rf_pipeline(int(n), int(d), seed))
                          for n in cfg.get("ml", "rf_num_trees").split(",")
                          for d in cfg.get("ml", "rf_max_depths").split(",")],
    }
    spark_auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    spark_aupr = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")

    results, models, curves, importances = {}, {}, {}, {}
    for family, candidates in grids.items():
        best = None
        tuning = []
        for params, pipeline in candidates:
            t = Timer()
            model = pipeline.fit(fit)
            train_s = t.elapsed
            y_val, s_val = to_numpy(with_scores(model, val))
            aupr = curve_metrics(y_val, s_val)["auc_pr"]
            tuning.append({**params, "val_auc_pr": round(aupr, 4), "training_seconds": train_s})
            log.info("%s %s -> AUC-PR validation %.4f (%.1fs)", family, params, aupr, train_s)
            if best is None or aupr > best[0]:
                best = (aupr, params, model, train_s, y_val, s_val)
        val_aupr, params, model, train_s, y_val, s_val = best
        threshold = best_threshold(y_val, s_val, beta=2.0)

        t = Timer()
        scored_test = with_scores(model, test).cache()
        y_test, s_test = to_numpy(scored_test)
        predict_s = t.elapsed
        c = curve_metrics(y_test, s_test)
        curves[family] = c
        model_uri = f"{lake_path(cfg, 'model_path')}/{family}"
        model.write().overwrite().save(model_uri)
        results[family] = {
            "algorithm": "LogisticRegression" if family == "logistic_regression" else "RandomForestClassifier",
            "best_params": params, "tuning": tuning, "val_auc_pr": round(val_aupr, 4),
            "test_auc_roc": round(c["auc_roc"], 4), "test_auc_pr": round(c["auc_pr"], 4),
            "spark_test_auc_roc": round(spark_auc.evaluate(scored_test), 4),
            "spark_test_auc_pr": round(spark_aupr.evaluate(scored_test), 4),
            "test_default": classification_metrics(y_test, s_test, 0.5),
            "test_tuned": classification_metrics(y_test, s_test, threshold),
            "training_seconds": train_s, "scoring_seconds": predict_s,
            "scoring_rows_per_s": round(len(y_test) / max(predict_s, 1e-6), 0),
            "model_complexity": (model.stages[-1].totalNumNodes if family == "random_forest"
                                 else int(model.stages[-1].coefficients.size) + 1),
            "model_uri": model_uri,
        }
        importances[family] = feature_importances(family, model)
        results[family]["top_features"] = importances[family][:10]
        models[family] = (model, scored_test)
        log.info("%s TEST : %s", family, {k: results[family][k] for k in ("test_auc_roc", "test_auc_pr", "test_tuned")})

    final_name = max(results, key=lambda k: results[k]["val_auc_pr"])
    final_model, final_scored = models[final_name]
    threshold = results[final_name]["test_tuned"]["threshold"]
    log.info("Modèle retenu : %s (seuil %.4f)", final_name, threshold)

    plot_results(results, curves, importances, out)
    version = dt.datetime.now(dt.timezone.utc).strftime("v%Y%m%d%H%M")
    report = {"version": version, "final_model": final_name, "split": split_info, "features": NUMERIC_FEATURES + ["type"],
              "models": results}
    write_json(os.path.join(out, "metrics.json"), report)
    upsert_documents(get_mongo_db(cfg)["ml_metrics"],
                     [{"_id": name, "version": version, "is_final": name == final_name, **res}
                      for name, res in results.items()] +
                     [{"_id": "comparison", "version": version, "final_model": final_name, "split": split_info}])

    model_ids = register_models(cfg, results, final_name, version)
    for name, (_, scored) in models.items():
        th = results[name]["test_tuned"]["threshold"]
        preds = scored.select("transaction_id", F.lit(model_ids[name]).alias("model_id"),
                              F.round("score", 5).alias("risk_score"),
                              (F.col("score") >= th).alias("predicted_fraud"))
        write_postgres_df(preds, cfg, "fraud_predictions")

    alerts = add_risk_reasons(final_scored.filter(F.col("score") >= threshold))
    alerts_pg = alerts.select("transaction_id", F.lit(model_ids[final_name]).alias("model_id"),
                              F.round("score", 5).alias("risk_score"),
                              F.concat_ws(" | ", "reasons").alias("risk_reasons"))
    write_postgres_df(alerts_pg, cfg, "fraud_alerts", num_partitions=1)
    alerts_mongo = alerts.select(
        F.col("transaction_id").alias("_id"), "transaction_id", F.round("score", 5).alias("risk_score"),
        F.lit(final_name).alias("model_name"), F.lit(version).alias("model_version"),
        F.lit(float(threshold)).alias("threshold"), "type", "amount", "event_time",
        F.col("nameOrig").alias("orig_account"), F.col("nameDest").alias("dest_account"),
        "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest", "reasons", "reason_codes",
        F.struct(F.round("orig_prev_mean_amount", 2).alias("orig_prev_mean_amount"), "orig_prev_tx_count",
                 "orig_tx_last_1h", "dest_distinct_orig_24h", "is_night", "orig_drained",
                 F.round("amount_to_balance", 3).alias("amount_to_balance")).alias("signals"),
        F.col("isFraud").alias("ground_truth"), F.lit("OUVERTE").alias("status"))
    n_alerts = write_mongo_df(alerts_mongo, cfg, "fraud_alerts")
    log.info("%d alertes publiées (PostgreSQL + MongoDB)", n_alerts)

    record_run(cfg, "partie3_ml", {
        "duration_s": timer.elapsed, "final_model": final_name, "version": version, "alerts": n_alerts,
        "split": split_info,
        "summary": {n: {"test_auc_roc": r["test_auc_roc"], "test_auc_pr": r["test_auc_pr"], **r["test_tuned"],
                        "training_seconds": r["training_seconds"]} for n, r in results.items()},
    })
    spark.stop()


if __name__ == "__main__":
    main()
