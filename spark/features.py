"""
Feature engineering pour la détection de fraude (Spark SQL / fenêtres).

Toutes les variables comportementales sont calculées avec des fenêtres
temporelles qui ne regardent que le PASSÉ de chaque transaction (ou la
transaction elle-même) : aucune fuite d'information du futur vers le modèle.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

SECONDS_HOUR, SECONDS_DAY = 3_600, 86_400

NUMERIC_FEATURES = [
    "log_amount",
    "hour", "is_night",
    "orig_prev_tx_count",
    "amount_to_mean_log_ratio",
    "amount_zscore",
    "orig_tx_last_1h",
    "log_orig_amount_last_24h",
    "dest_tx_last_24h",
    "dest_distinct_orig_24h",
    "pair_prev_count", "is_new_beneficiary",
    "log_secs_since_prev_tx",
    "amount_to_balance",
    "orig_drained",
    "slog_error_balance_orig", "slog_error_balance_dest",
    "dest_is_merchant", "dest_balance_zero",
    "log_old_balance_orig",
    "isFlaggedFraud",
]


def _slog(c: Column) -> Column:
    """Logarithme signé : compresse les grandes valeurs en conservant le signe."""
    return F.signum(c) * F.log1p(F.abs(c))


def build_features(tx: DataFrame) -> DataFrame:
    df = tx.withColumn("ts", F.col("event_time").cast("long"))

    w_orig_hist = (Window.partitionBy("nameOrig").orderBy("ts", "transaction_id")
                   .rowsBetween(Window.unboundedPreceding, -1))
    w_orig_order = Window.partitionBy("nameOrig").orderBy("ts", "transaction_id")
    w_orig_1h = Window.partitionBy("nameOrig").orderBy("ts").rangeBetween(-SECONDS_HOUR, 0)
    w_orig_24h = Window.partitionBy("nameOrig").orderBy("ts").rangeBetween(-SECONDS_DAY, 0)
    w_dest_24h = Window.partitionBy("nameDest").orderBy("ts").rangeBetween(-SECONDS_DAY, 0)
    w_pair_hist = (Window.partitionBy("nameOrig", "nameDest").orderBy("ts", "transaction_id")
                   .rowsBetween(Window.unboundedPreceding, -1))

    df = (df
          .withColumn("log_amount", F.log1p("amount"))
          .withColumn("hour", F.hour("event_time"))
          .withColumn("is_night", (F.col("hour") < 6).cast("int"))
          .withColumn("orig_prev_tx_count", F.count("amount").over(w_orig_hist))
          .withColumn("orig_prev_mean_amount", F.avg("amount").over(w_orig_hist))
          .withColumn("orig_prev_std_amount", F.stddev_pop("amount").over(w_orig_hist))
          .withColumn("amount_to_mean_log_ratio",
                      F.when(F.col("orig_prev_tx_count") > 0,
                             F.log1p("amount") - F.log1p("orig_prev_mean_amount")).otherwise(F.lit(0.0)))
          .withColumn("amount_zscore",
                      F.when(F.col("orig_prev_tx_count") > 1,
                             F.least(F.lit(50.0), (F.col("amount") - F.col("orig_prev_mean_amount")) /
                                     (F.col("orig_prev_std_amount") + 1.0))).otherwise(F.lit(0.0)))
          .withColumn("orig_tx_last_1h", F.count("*").over(w_orig_1h))
          .withColumn("log_orig_amount_last_24h", F.log1p(F.sum("amount").over(w_orig_24h)))
          .withColumn("dest_tx_last_24h", F.count("*").over(w_dest_24h))
          .withColumn("dest_distinct_orig_24h", F.size(F.collect_set("nameOrig").over(w_dest_24h)))
          .withColumn("pair_prev_count", F.count("amount").over(w_pair_hist))
          .withColumn("is_new_beneficiary", ((F.col("pair_prev_count") == 0) &
                                             (F.col("orig_prev_tx_count") > 0)).cast("int"))
          .withColumn("secs_since_prev_tx", F.col("ts") - F.lag("ts").over(w_orig_order))
          .withColumn("log_secs_since_prev_tx",
                      F.log1p(F.coalesce(F.col("secs_since_prev_tx"), F.lit(7 * SECONDS_DAY)).cast("double")))
          .withColumn("amount_to_balance", F.least(F.lit(10.0), F.col("amount") / (F.col("oldbalanceOrg") + 1.0)))
          .withColumn("orig_drained", ((F.col("oldbalanceOrg") > 0) & (F.col("newbalanceOrig") <= 0.01) &
                                       (F.col("type") != "CASH_IN")).cast("int"))
          .withColumn("error_balance_orig",
                      F.when(F.col("type") == "CASH_IN",
                             F.col("oldbalanceOrg") + F.col("amount") - F.col("newbalanceOrig"))
                       .otherwise(F.col("newbalanceOrig") + F.col("amount") - F.col("oldbalanceOrg")))
          .withColumn("dest_is_merchant", F.col("nameDest").startswith("M").cast("int"))
          .withColumn("error_balance_dest",
                      F.when(F.col("dest_is_merchant") == 1, F.lit(0.0))
                       .when(F.col("type") == "CASH_IN",
                             F.col("oldbalanceDest") - F.col("amount") - F.col("newbalanceDest"))
                       .otherwise(F.col("oldbalanceDest") + F.col("amount") - F.col("newbalanceDest")))
          .withColumn("slog_error_balance_orig", _slog(F.col("error_balance_orig")))
          .withColumn("slog_error_balance_dest", _slog(F.col("error_balance_dest")))
          .withColumn("dest_balance_zero", ((F.col("dest_is_merchant") == 0) & (F.col("oldbalanceDest") == 0) &
                                            (F.col("newbalanceDest") == 0)).cast("int"))
          .withColumn("log_old_balance_orig", F.log1p("oldbalanceOrg"))
          .withColumn("isFlaggedFraud", F.col("isFlaggedFraud").cast("int"))
          .withColumn("label", F.col("isFraud").cast("double")))
    return df


def _fmt_num(c: Column, decimals: int) -> Column:
    """Nombre au format français : 61 965,79 (espace pour les milliers, virgule décimale)."""
    return F.translate(F.format_number(c, decimals), ",.", " ,")


def _fmt_eur(c: Column) -> Column:
    return F.concat(_fmt_num(c, 2), F.lit(" €"))


def add_risk_reasons(df: DataFrame) -> DataFrame:
    """Motifs lisibles du score de risque (règles d'explication sur les variables).

    Ces motifs alimentent l'agent d'IA générative (Partie 4)."""
    rules = [
        ("SOLDE_VIDE", F.col("orig_drained") == 1,
         F.concat(F.lit("Le solde du compte émetteur a été entièrement vidé ("),
                  _fmt_eur(F.col("oldbalanceOrg")), F.lit(" -> 0 €)"))),
        ("MONTANT_INHABITUEL", (F.col("orig_prev_tx_count") > 0) & (F.col("amount_to_mean_log_ratio") > 1.6),
         F.concat(F.lit("Montant "), _fmt_num(F.col("amount") / (F.col("orig_prev_mean_amount") + 1.0), 1),
                  F.lit(" fois supérieur à la moyenne habituelle du compte ("),
                  _fmt_eur(F.col("orig_prev_mean_amount")), F.lit(")"))),
        ("PART_SOLDE", (F.col("orig_drained") == 0) & (F.col("amount_to_balance") >= 0.8) &
         (F.col("type") != "CASH_IN"),
         F.concat(F.lit("L'opération engage "), _fmt_num(F.least(F.lit(1.0), F.col("amount_to_balance")) * 100, 0),
                  F.lit(" % du solde disponible"))),
        ("NUIT", F.col("is_night") == 1,
         F.concat(F.lit("Opération réalisée de nuit ("), F.date_format("event_time", "HH:mm"), F.lit(" UTC)"))),
        ("RAFALE", F.col("orig_tx_last_1h") >= 3,
         F.concat(F.col("orig_tx_last_1h").cast("string"), F.lit(" opérations en moins d'une heure depuis ce compte"))),
        ("BENEFICIAIRE_COLLECTEUR", F.col("dest_distinct_orig_24h") >= 3,
         F.concat(F.lit("Le bénéficiaire a reçu des fonds de "), F.col("dest_distinct_orig_24h").cast("string"),
                  F.lit(" comptes différents en 24 h (profil de compte collecteur)"))),
        ("NOUVEAU_BENEFICIAIRE", (F.col("is_new_beneficiary") == 1) & F.col("type").isin("TRANSFER", "CASH_OUT"),
         F.lit("Premier virement vers ce bénéficiaire")),
        ("TYPE_A_RISQUE", F.col("type").isin("TRANSFER", "CASH_OUT") & (F.col("amount") >= 5000),
         F.concat(F.lit("Opération de type "), F.col("type"), F.lit(" d'un montant élevé ("), _fmt_eur(F.col("amount")),
                  F.lit(")"))),
        ("SOLDE_INCOHERENT", F.abs(F.col("error_balance_dest")) > 1.0,
         F.lit("Incohérence entre le montant et l'évolution du solde du bénéficiaire")),
        ("SEUIL_REGLEMENTAIRE", F.col("isFlaggedFraud") == 1,
         F.lit("Virement supérieur au seuil de contrôle de 200 000 €")),
    ]
    codes = F.filter(F.array(*[F.when(cond, F.lit(code)) for code, cond, _ in rules]), lambda x: x.isNotNull())
    texts = F.filter(F.array(*[F.when(cond, text) for _, cond, text in rules]), lambda x: x.isNotNull())
    return (df.withColumn("reason_codes", codes)
              .withColumn("reasons", F.when(F.size(texts) > 0, texts)
                          .otherwise(F.array(F.lit("Combinaison de signaux faibles détectée par le modèle")))))
