"""
PARTIE 4 - Agent IA d'explication des alertes de fraude (IA générative)

Pour chaque transaction marquée frauduleuse par le modèle Spark (Partie 3),
l'agent enchaîne les étapes suivantes :
  1. RÉCUPÉRER  : métadonnées de l'alerte et motifs du score (MongoDB) +
                  historique du compte émetteur (PostgreSQL)
  2. EXPLIQUER  : génération d'une explication vulgarisée pour le conseiller
  3. RÉDIGER    : génération d'un email personnalisé, rassurant et sécurisé
                  demandant au client de valider l'opération dans son application
  4. CONTRÔLER  : garde-fous automatiques (aucune demande de code, aucun lien,
                  aucun chiffre inventé...) ; nouvelle tentative guidée puis
                  repli sur un gabarit si nécessaire
  5. ÉVALUER / TRACER : métriques de qualité, stockage MongoDB + PostgreSQL,
                  fichiers Markdown pour la démonstration
  6. ENVOYER    : email au client et au conseiller via SMTP (Mailpit en démo,
                  consultable sur http://localhost:8025)
"""
from __future__ import annotations

import datetime as dt
import os
import re
import sys
from statistics import mean
from typing import Dict, List, Tuple

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "spark"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import (Timer, get_logger, get_mongo_db, load_config,  # noqa: E402
                    output_dir, pg_connection, record_run, upsert_documents,
                    write_json)
from llm_client import LLMUnavailable, TemplateClient, build_client  # noqa: E402
import mailer  # noqa: E402
import prompts  # noqa: E402

log = get_logger("genai")

TYPE_LABELS = {"PAYMENT": "paiement", "TRANSFER": "virement", "CASH_OUT": "retrait d'espèces",
               "CASH_IN": "dépôt d'espèces", "DEBIT": "prélèvement"}
DAYS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]
MONTHS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre",
          "novembre", "décembre"]
CREDENTIALS = re.compile(r"mot de passe|code|identifiant|num[ée]ro de (votre )?carte|cryptogramme|\bpin\b|\biban\b",
                         re.IGNORECASE)
NEGATION = re.compile(r"\bjamais\b|\bne\b|\bn['’]|\baucun", re.IGNORECASE)
FORBIDDEN = {
    "lien": re.compile(r"https?://|www\.|\.com\b|\.fr\b|cliquez", re.IGNORECASE),
    "telephone": re.compile(r"\b0[1-9](?:[ .-]?\d{2}){4}\b|\+33"),
    "detail_technique": re.compile(r"\bscore\b|mod[èe]le|algorithme|random forest|r[ée]gression", re.IGNORECASE),
}


def fmt_amount(x: float) -> str:
    return f"{x:,.2f}".replace(",", " ").replace(".", ",") + " €"


def fmt_date(ts) -> str:
    if isinstance(ts, str):
        ts = dt.datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return f"{DAYS[ts.weekday()]} {ts.day} {MONTHS[ts.month - 1]} {ts.year} à {ts:%H:%M} (UTC)"


def mask_account(acc: str) -> str:
    """Pseudonymisation (RGPD) : seuls la lettre de type et les 4 derniers chiffres sont visibles."""
    if not acc or len(acc) < 6:
        return "****"
    return acc[0] + "*" * (len(acc) - 5) + acc[-4:]


def get_account_history(cfg, account: str, before) -> Tuple[str, dict]:
    """Outil de l'agent : profil historique du compte émetteur (PostgreSQL)."""
    try:
        with pg_connection(cfg, role="app") as conn, conn.cursor() as c:
            c.execute("""SELECT COUNT(*), COALESCE(AVG(amount), 0), COUNT(DISTINCT dest_account_id), MIN(event_time)
                         FROM transactions WHERE orig_account_id = %s AND event_time < %s""", (account, before))
            n, avg_amount, n_dest, first = c.fetchone()
        facts = {"n_previous": int(n), "avg_amount": float(avg_amount), "distinct_beneficiaries": int(n_dest),
                 "first_seen": first.isoformat() if first else None}
        if n == 0:
            return "aucune opération antérieure connue sur la période analysée", facts
        return (f"{n} opération(s) antérieure(s) sur la période, montant moyen {fmt_amount(float(avg_amount))}, "
                f"{n_dest} bénéficiaire(s) distinct(s)"), facts
    except Exception as exc:
        log.warning("Historique PostgreSQL indisponible (%s) : utilisation des signaux de l'alerte", exc)
        return "historique détaillé indisponible", {}


def build_facts(cfg, alert: dict) -> dict:
    history, history_facts = get_account_history(cfg, alert["orig_account"], alert["event_time"])
    threshold = float(alert.get("threshold", 0.5))
    return {
        "transaction_id": alert["transaction_id"],
        "date": fmt_date(alert["event_time"]),
        "type": alert["type"],
        "type_label": TYPE_LABELS.get(alert["type"], alert["type"].lower()),
        "amount_value": float(alert["amount"]),
        "amount": fmt_amount(float(alert["amount"])),
        "orig_masked": mask_account(alert["orig_account"]),
        "dest_masked": mask_account(alert["dest_account"]),
        "score": float(alert["risk_score"]),
        "score_pct": f"{100 * float(alert['risk_score']):.0f} %",
        "threshold_pct": f"{100 * threshold:.0f} %",
        "reasons": list(alert.get("reasons", [])),
        "reasons_bullets": "\n".join(f"  * {r}" for r in alert.get("reasons", [])),
        "history": history,
        "history_facts": history_facts,
    }


def email_issues(text: str, bank_name: str) -> List[str]:
    issues = []
    for sentence in re.split(r"(?<=[.!?])\s+|\n+", text):
        if CREDENTIALS.search(sentence) and not NEGATION.search(sentence):
            issues.append("demande d'informations confidentielles")
            break
    for name, pattern in FORBIDDEN.items():
        if pattern.search(text):
            issues.append(f"contenu interdit : {name}")
    if not re.search(r"application", text, re.IGNORECASE):
        issues.append("invitation à utiliser l'application absente")
    if not text.lower().lstrip().startswith("objet"):
        issues.append("ligne d'objet absente")
    if "madame" not in text.lower():
        issues.append("formule d'appel absente")
    n_words = len(re.findall(r"\w+", text))
    if not 60 <= n_words <= 260:
        issues.append(f"longueur inadaptée ({n_words} mots)")
    return issues


def advisor_issues(text: str, facts: dict) -> List[str]:
    issues = []
    n_words = len(re.findall(r"\w+", text))
    if not 50 <= n_words <= 300:
        issues.append(f"longueur inadaptée ({n_words} mots)")
    integer_part = str(int(facts["amount_value"]))
    if integer_part not in re.sub(r"[\s  ]", "", text):
        issues.append("montant de l'opération absent")
    return issues


def count_syllables(word: str) -> int:
    return max(1, len(re.findall(r"[aeiouyàâäéèêëîïôöùûüœ]+", word.lower())))


def flesch_fr(text: str) -> float:
    """Indice de lisibilité de Kandel & Moles (adaptation française de Flesch)."""
    words = re.findall(r"[A-Za-zÀ-ÿœŒ']+", text)
    sentences = max(1, len(re.findall(r"[.!?]+", text)))
    if not words:
        return 0.0
    syllables = sum(count_syllables(w) for w in words)
    return round(207 - 1.015 * (len(words) / sentences) - 73.6 * (syllables / len(words)), 1)


def grounding_score(text: str, facts: dict) -> float:
    """Part des nombres du texte présents dans les faits fournis (anti-hallucination)."""
    facts_blob = re.sub(r"[\s  ]", "", " ".join(str(v) for v in facts.values()))
    numbers = [re.sub(r"[\s  ]", "", n) for n in re.findall(r"\d[\d\s  .,]*\d|\d", text)]
    numbers = [n.rstrip(".,") for n in numbers if n.rstrip(".,")]
    if not numbers:
        return 1.0
    return round(sum(1 for n in numbers if n in facts_blob) / len(numbers), 3)


def evaluate(advisor: str, email: str, facts: dict, bank_name: str) -> dict:
    a_issues, e_issues = advisor_issues(advisor, facts), email_issues(email, bank_name)
    reasons_covered = sum(1 for r in facts["reasons"][:3]
                          if any(w in advisor.lower() for w in re.findall(r"[a-zéèêàç]{6,}", r.lower())[:3]))
    return {
        "advisor_words": len(re.findall(r"\w+", advisor)),
        "email_words": len(re.findall(r"\w+", email)),
        "advisor_readability_fr": flesch_fr(advisor),
        "email_readability_fr": flesch_fr(email),
        "advisor_grounding": grounding_score(advisor, facts),
        "email_grounding": grounding_score(email, facts),
        "reasons_coverage": round(reasons_covered / max(1, min(3, len(facts["reasons"]))), 2),
        "email_guardrails_ok": not e_issues,
        "advisor_checks_ok": not a_issues,
        "issues": a_issues + e_issues,
    }


class FraudExplanationAgent:
    def __init__(self, cfg):
        self.cfg = cfg
        self.bank = cfg.get("genai", "bank_name")
        self.client = build_client(cfg)
        try:
            self.client.check()
        except LLMUnavailable as exc:
            log.warning("LLM indisponible (%s) -> repli sur les gabarits", exc)
            self.client = TemplateClient()
        log.info("Générateur utilisé : %s", self.client.name)

    def _generate(self, messages) -> Tuple[str, float, int]:
        r = self.client.chat(messages)
        return r.text, r.latency_s, r.completion_tokens

    def explain(self, alert: dict) -> dict:
        timer = Timer()
        facts = build_facts(self.cfg, alert)
        attempts, latency, tokens, generator = 0, 0.0, 0, self.client.name

        if isinstance(self.client, TemplateClient):
            advisor, email = prompts.template_advisor(facts), prompts.template_email(facts, self.bank)
        else:
            try:
                advisor, l1, t1 = self._generate([
                    {"role": "system", "content": prompts.SYSTEM_ADVISOR},
                    {"role": "user", "content": prompts.USER_ADVISOR.format(**facts)}])
                messages = [{"role": "system", "content": prompts.SYSTEM_EMAIL.format(bank_name=self.bank)},
                            {"role": "user", "content": prompts.USER_EMAIL.format(bank_name=self.bank, **facts)}]
                email, l2, t2 = self._generate(messages)
                attempts, latency, tokens = 1, l1 + l2, t1 + t2
                issues = email_issues(email, self.bank)
                if issues:
                    log.info("Email %s refusé par les garde-fous (%s) : nouvelle tentative", facts["transaction_id"], issues)
                    messages += [{"role": "assistant", "content": email},
                                 {"role": "user", "content": prompts.RETRY_EMAIL.format(issues=", ".join(issues))}]
                    email, l3, t3 = self._generate(messages)
                    attempts, latency, tokens = 2, latency + l3, tokens + t3
                    if email_issues(email, self.bank):
                        log.warning("Email %s toujours non conforme : gabarit de sécurité utilisé", facts["transaction_id"])
                        email, generator = prompts.template_email(facts, self.bank), f"{self.client.name}+template-email"
                if advisor_issues(advisor, facts):
                    advisor += f"\n\n(Rappel des faits : {facts['type_label']} de {facts['amount']} le {facts['date']}.)"
            except Exception as exc:
                log.warning("Erreur LLM (%s) : gabarits utilisés pour %s", exc, facts["transaction_id"])
                advisor, email = prompts.template_advisor(facts), prompts.template_email(facts, self.bank)
                generator = "template-fallback"

        evaluation = evaluate(advisor, email, facts, self.bank)
        return {"_id": facts["transaction_id"], "transaction_id": facts["transaction_id"],
                "risk_score": facts["score"], "advisor_explanation": advisor, "client_email": email,
                "generator": generator, "attempts": attempts, "llm_latency_s": round(latency, 2),
                "completion_tokens": tokens, "total_seconds": timer.elapsed, "evaluation": evaluation,
                "facts": {k: v for k, v in facts.items() if k not in ("reasons_bullets",)},
                "generated_at": dt.datetime.now(dt.timezone.utc)}


def persist(cfg, results: List[dict]) -> None:
    db = get_mongo_db(cfg)
    upsert_documents(db["fraud_explanations"], results)
    for r in results:
        db["fraud_alerts"].update_one({"_id": r["transaction_id"]}, {"$set": {"status": "EN_COURS", "explained": True}})
    try:
        with pg_connection(cfg) as conn, conn.cursor() as c:
            for r in results:
                c.execute("""UPDATE fraud_alerts SET advisor_explanation=%s, client_email=%s, llm_model=%s,
                             generated_at=%s, status='EN_COURS' WHERE transaction_id=%s""",
                          (r["advisor_explanation"], r["client_email"], r["generator"], r["generated_at"],
                           r["transaction_id"]))
    except Exception as exc:
        log.warning("Mise à jour PostgreSQL impossible : %s", exc)

    out = output_dir(cfg, "genai")
    for r in results:
        f, e = r["facts"], r["evaluation"]
        with open(os.path.join(out, f"alerte_{r['transaction_id']}.md"), "w", encoding="utf-8") as fh:
            fh.write(f"# Alerte {r['transaction_id']} - risque {f['score_pct']}\n\n")
            fh.write(f"*{f['type_label'].capitalize()} de {f['amount']} - {f['date']} - "
                     f"{f['orig_masked']} -> {f['dest_masked']}*\n\n")
            fh.write("## Motifs du score de risque\n\n" + "\n".join(f"- {x}" for x in f["reasons"]) + "\n\n")
            fh.write("## Explication pour le conseiller\n\n" + r["advisor_explanation"] + "\n\n")
            fh.write("## Email au client\n\n```text\n" + r["client_email"] + "\n```\n\n")
            fh.write(f"## Contrôle qualité\n\n- Générateur : `{r['generator']}` ({r['attempts']} tentative(s), "
                     f"{r['llm_latency_s']} s)\n- Garde-fous email : {'OK' if e['email_guardrails_ok'] else 'NON CONFORME'}\n"
                     f"- Ancrage des chiffres (conseiller / email) : {e['advisor_grounding']:.0%} / {e['email_grounding']:.0%}\n"
                     f"- Lisibilité (Kandel-Moles) : {e['advisor_readability_fr']} / {e['email_readability_fr']}\n")


def main() -> None:
    cfg = load_config()
    timer = Timer()
    db = get_mongo_db(cfg)
    max_alerts = cfg.getint("genai", "max_alerts")
    alerts = list(db["fraud_alerts"].find({}).sort("risk_score", -1).limit(max_alerts))
    if not alerts:
        log.warning("Aucune alerte à traiter : exécuter d'abord ml_job.py")
        record_run(cfg, "partie4_genai", {"alerts_processed": 0})
        return
    agent = FraudExplanationAgent(cfg)
    results = []
    for alert in alerts:
        r = agent.explain(alert)
        log.info("Alerte %s traitée par %s en %.1fs (garde-fous email : %s)", r["transaction_id"], r["generator"],
                 r["total_seconds"], "OK" if r["evaluation"]["email_guardrails_ok"] else "KO")
        results.append(r)
    persist(cfg, results)
    mail_statuses = mailer.send_alerts(cfg, results)
    for st in mail_statuses:
        db["fraud_explanations"].update_one({"_id": st["transaction_id"]},
                                            {"$set": {"email_status": {k: v for k, v in st.items() if k != "transaction_id"}}})
    evals = [r["evaluation"] for r in results]
    summary = {
        "duration_s": timer.elapsed, "alerts_processed": len(results), "generator": agent.client.name,
        "avg_llm_latency_s": round(mean(r["llm_latency_s"] for r in results), 2),
        "email_guardrails_pass_rate": round(mean(1.0 if e["email_guardrails_ok"] else 0.0 for e in evals), 3),
        "avg_advisor_grounding": round(mean(e["advisor_grounding"] for e in evals), 3),
        "avg_email_grounding": round(mean(e["email_grounding"] for e in evals), 3),
        "avg_reasons_coverage": round(mean(e["reasons_coverage"] for e in evals), 3),
        "avg_advisor_readability_fr": round(mean(e["advisor_readability_fr"] for e in evals), 1),
        "avg_email_readability_fr": round(mean(e["email_readability_fr"] for e in evals), 1),
        "retries": sum(1 for r in results if r["attempts"] > 1),
        "emails_sent": sum(2 for st in mail_statuses if st["sent"]),
    }
    write_json(os.path.join(output_dir(cfg, "genai"), "genai_evaluation.json"),
               {"summary": summary, "details": [{k: v for k, v in r.items() if k != "facts"} for r in results]})
    record_run(cfg, "partie4_genai", summary)
    log.info("Agent IA terminé : %s", summary)


if __name__ == "__main__":
    main()
