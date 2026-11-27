"""Tests de l'envoi des alertes par email (serveur SMTP simulé)."""
import configparser

import mailer

CFG = configparser.ConfigParser()
CFG.read_dict({"mail": {"enabled": "true", "smtp_host": "mailpit", "smtp_port": "1025",
                        "sender": "Service Sécurité <securite@banque-demo.test>",
                        "advisor_recipient": "conseiller.fraude@banque-demo.test",
                        "client_domain": "clients.banque-demo.test"}})

RESULT = {"transaction_id": "TX00001234", "generator": "template",
          "advisor_explanation": "Virement inhabituel vidant le compte.",
          "client_email": "Objet : Confirmation d'une opération\n\nMadame, Monsieur,\n\nMerci de valider.",
          "facts": {"orig_masked": "C******0587", "dest_masked": "C******5063", "score_pct": "97 %",
                    "threshold_pct": "41 %", "type_label": "virement", "amount": "14 260,52 €",
                    "date": "mardi 3 novembre 2026 à 02:15 (UTC)", "reasons": ["Solde entièrement vidé"]}}


class FakeSMTP:
    sent = []

    def __init__(self, host, port, timeout=None):
        self.host, self.port = host, port

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def send_message(self, msg):
        FakeSMTP.sent.append(msg)


def test_objet_extrait_du_texte_genere():
    subject, body = mailer.split_subject(RESULT["client_email"], "défaut")
    assert subject == "Confirmation d'une opération"
    assert body.startswith("Madame, Monsieur,")


def test_messages_client_et_conseiller():
    client, advisor = mailer.build_messages(CFG, RESULT)
    assert client["To"] == "client.0587@clients.banque-demo.test"
    assert "Objet" not in client.get_content()
    assert advisor["To"] == "conseiller.fraude@banque-demo.test"
    assert "TX00001234" in advisor["Subject"] and "Solde entièrement vidé" in advisor.get_content()


def test_envoi_smtp(monkeypatch):
    FakeSMTP.sent = []
    monkeypatch.setattr(mailer.smtplib, "SMTP", FakeSMTP)
    statuses = mailer.send_alerts(CFG, [RESULT])
    assert statuses[0]["sent"] and len(FakeSMTP.sent) == 2


def test_serveur_injoignable(monkeypatch):
    def boom(*a, **k):
        raise OSError("connexion refusée")
    monkeypatch.setattr(mailer.smtplib, "SMTP", boom)
    statuses = mailer.send_alerts(CFG, [RESULT])
    assert statuses == [{"transaction_id": "TX00001234", "sent": False, "error": "connexion refusée"}]
