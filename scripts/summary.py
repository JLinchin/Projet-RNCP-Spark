"""
Synthèse finale de l'exécution : agrège les indicateurs produits par chaque
étape et écrit output/RESULTATS.md (tableau de bord texte de la démonstration).
"""
from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
from common import load_config, output_dir  # noqa: E402


def load(path: str) -> dict:
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {}


def pct(x) -> str:
    return "n/d" if x is None else f"{100 * x:.1f} %"


def main() -> int:
    cfg = load_config()
    base = output_dir(cfg)
    logs = lambda n: load(os.path.join(base, "logs", n))  # noqa: E731
    prod, stream, lab = logs("producer_stats.json"), logs("partie1_streaming_summary.json"), logs("partie2_datalab_summary.json")
    gephi, ml, genai = logs("partie2_gephi_export_summary.json"), load(os.path.join(base, "ml", "metrics.json")), \
        load(os.path.join(base, "genai", "genai_evaluation.json")).get("summary", {})
    perf = load(os.path.join(base, "perf", "load_test.json"))

    q = lab.get("quality", {})
    lines = ["# Résultats de l'exécution du pipeline", "",
             "## Partie 1 - Ingestion Kafka et streaming Spark", "",
             "| Indicateur | Valeur |", "|---|---|",
             f"| Messages publiés dans Kafka | {prod.get('messages_sent', 'n/d')} (dont {prod.get('injected_noise_messages', 'n/d')} doublons/défectueux) |",
             f"| Débit du producteur | {prod.get('throughput_msg_s', 'n/d')} msg/s |",
             f"| Transactions valides écrites sur HDFS (Parquet) | {q.get('rows', 'n/d')} |",
             f"| Complétude / doublons résiduels | {q.get('completeness_pct', 'n/d')} % / {q.get('duplicate_ids', 'n/d')} |",
             f"| Débit moyen / max du streaming | {stream.get('avg_processed_rows_per_s', 'n/d')} / {stream.get('max_processed_rows_per_s', 'n/d')} lignes/s |",
             f"| Latence micro-batch p50 / p95 | {stream.get('batch_latency_ms_p50', 'n/d')} / {stream.get('batch_latency_ms_p95', 'n/d')} ms |",
             f"| Compaction raw -> curated | {lab.get('raw_usage', {}).get('files', 'n/d')} -> {lab.get('curated_usage', {}).get('files', 'n/d')} fichiers |",
             "", "## Partie 2 - Data Lab et analyse de réseau", "",
             f"- Graphe : {lab.get('graph', {}).get('nodes', 'n/d')} noeuds, {lab.get('graph', {}).get('edges', 'n/d')} arêtes "
             f"({lab.get('graph', {}).get('suspect_edges', 'n/d')} arêtes frauduleuses)"]
    for view, s in gephi.get("views", {}).items():
        lines.append(f"- Vue `{view}` : {s['nodes']} noeuds, {s['edges']} arêtes, {s['communities']} communautés, "
                     f"modularité {s['modularity']}")
    lines.append(f"- Hubs du réseau de virements impliqués dans une fraude (top {len(gephi.get('top_hubs', []))}) : "
                 f"{pct(gephi.get('hub_precision_at_n'))}")
    lines += ["", "## Partie 3 - Modèles de détection (jeu de test temporel)", "",
              "| Modèle | AUC-ROC | AUC-PR | Rappel | Précision | F2 | Seuil | Entraînement |",
              "|---|---|---|---|---|---|---|---|"]
    for name, r in ml.get("models", {}).items():
        t = r["test_tuned"]
        star = " (retenu)" if name == ml.get("final_model") else ""
        lines.append(f"| {name}{star} | {r['test_auc_roc']} | {r['test_auc_pr']} | {pct(t['recall'])} | "
                     f"{pct(t['precision'])} | {t['f2']} | {t['threshold']} | {r['training_seconds']} s |")
    lines += ["", "## Partie 4 - Agent IA générative", "",
              f"- Alertes expliquées : {genai.get('alerts_processed', 'n/d')} (générateur : `{genai.get('generator', 'n/d')}`)",
              f"- Latence moyenne LLM : {genai.get('avg_llm_latency_s', 'n/d')} s",
              f"- Emails conformes aux garde-fous : {pct(genai.get('email_guardrails_pass_rate'))}",
              f"- Ancrage des chiffres (conseiller / email) : {pct(genai.get('avg_advisor_grounding'))} / "
              f"{pct(genai.get('avg_email_grounding'))}",
              "", "## Tests de charge et d'intégrité", ""]
    pg = perf.get("postgres", {}).get("mixed_workload", {})
    integ = perf.get("integrity", {})
    api = perf.get("api", {})
    lines += [f"- PostgreSQL (2000 requêtes, 8 clients) : {pg.get('throughput_req_s', 'n/d')} req/s, "
              f"p95 {pg.get('p95_ms', 'n/d')} ms, erreurs {pg.get('errors', 'n/d')}",
              f"- Cohérence streaming (MongoDB) / batch (PostgreSQL) : {integ.get('stream_batch_consistent', 'n/d')}",
              f"- MongoDB (1000 requêtes) : p95 {perf.get('mongodb', {}).get('p95_ms', 'n/d')} ms",
              f"- API : p95 {api.get('load_admin', {}).get('p95_ms', 'n/d')} ms ; sécurité {api.get('security', 'n/d')}",
              "", "Fichiers : `output/gephi/` (GEXF/CSV pour Gephi), `output/ml/` (courbes, matrices), "
              "`output/genai/` (explications et emails), `output/perf/`, `output/logs/`."]
    text = "\n".join(lines) + "\n"
    with open(os.path.join(base, "RESULTATS.md"), "w", encoding="utf-8") as fh:
        fh.write(text)
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
