"""
PARTIE 4 - Envoi des alertes par email (SMTP)

En démonstration, les emails sont envoyés au serveur Mailpit du cluster :
aucun message ne quitte la plateforme, ils sont consultables sur
http://localhost:8025.
"""
from __future__ import annotations

import datetime as dt
import smtplib
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
from typing import List, Tuple

from common import get_logger

log = get_logger("mailer")


def split_subject(text: str, default: str) -> Tuple[str, str]:
    lines = text.strip().splitlines()
    if lines and lines[0].lower().startswith("objet"):
        subject = lines[0].split(":", 1)[-1].strip() or default
        return subject, "\n".join(lines[1:]).strip()
    return default, text.strip()


def client_address(r: dict, domain: str) -> str:
    suffix = r["facts"]["orig_masked"][-4:]
    return f"client.{suffix}@{domain}"


def build_messages(cfg, r: dict) -> List[EmailMessage]:
    sender = cfg.get("mail", "sender")
    f = r["facts"]
    subject, body = split_subject(r["client_email"], f"Confirmation d'une opération sur votre compte {f['orig_masked']}")

    client = EmailMessage()
    client["From"] = sender
    client["To"] = client_address(r, cfg.get("mail", "client_domain"))
    client["Subject"] = subject
    client["Date"] = formatdate(localtime=True)
    client["Message-ID"] = make_msgid(domain="banque-demo.test")
    client["X-Transaction-Id"] = r["transaction_id"]
    client.set_content(body)

    advisor = EmailMessage()
    advisor["From"] = sender
    advisor["To"] = cfg.get("mail", "advisor_recipient")
    advisor["Subject"] = f"[Alerte fraude {f['score_pct']}] {f['type_label'].capitalize()} de {f['amount']} - {r['transaction_id']}"
    advisor["Date"] = formatdate(localtime=True)
    advisor["Message-ID"] = make_msgid(domain="banque-demo.test")
    advisor["X-Transaction-Id"] = r["transaction_id"]
    advisor.set_content(
        f"Transaction : {r['transaction_id']}\n"
        f"Opération   : {f['type_label']} de {f['amount']} le {f['date']}\n"
        f"Comptes     : {f['orig_masked']} -> {f['dest_masked']}\n"
        f"Risque      : {f['score_pct']} (seuil {f['threshold_pct']})\n\n"
        "Motifs du score :\n" + "\n".join(f"  - {x}" for x in f["reasons"]) + "\n\n"
        "Explication :\n" + r["advisor_explanation"] + "\n\n"
        f"Un email de validation a été envoyé au client ({client['To']}).\n"
        f"Générateur : {r['generator']}\n")
    return [client, advisor]


def send_alerts(cfg, results: List[dict]) -> List[dict]:
    if not cfg.has_section("mail") or not cfg.getboolean("mail", "enabled", fallback=False):
        log.info("Envoi des emails désactivé (section [mail] de config.ini)")
        return []
    host, port = cfg.get("mail", "smtp_host"), cfg.getint("mail", "smtp_port")
    statuses = []
    try:
        with smtplib.SMTP(host, port, timeout=10) as smtp:
            for r in results:
                recipients = []
                for msg in build_messages(cfg, r):
                    smtp.send_message(msg)
                    recipients.append(msg["To"])
                statuses.append({"transaction_id": r["transaction_id"], "sent": True, "recipients": recipients,
                                 "sent_at": dt.datetime.now(dt.timezone.utc)})
                log.info("Alerte %s envoyée par email à %s", r["transaction_id"], ", ".join(recipients))
    except (OSError, smtplib.SMTPException) as exc:
        log.warning("Serveur SMTP %s:%s injoignable (%s) : emails non envoyés", host, port, exc)
        done = {s["transaction_id"] for s in statuses}
        statuses += [{"transaction_id": r["transaction_id"], "sent": False, "error": str(exc)}
                     for r in results if r["transaction_id"] not in done]
    return statuses
