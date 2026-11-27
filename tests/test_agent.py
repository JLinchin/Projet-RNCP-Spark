"""Tests de l'agent IA : formatage, pseudonymisation, garde-fous et évaluation."""
import datetime as dt

import pytest

import prompts
from fraud_agent import (advisor_issues, email_issues, evaluate, flesch_fr, fmt_amount, fmt_date,
                         grounding_score, mask_account)

BANK = "Banque Démo FinTech"


@pytest.fixture
def facts():
    return {"transaction_id": "TX00001234", "date": fmt_date(dt.datetime(2026, 11, 3, 2, 15)),
            "type": "TRANSFER", "type_label": "virement", "amount_value": 14260.52, "amount": fmt_amount(14260.52),
            "orig_masked": mask_account("C3923580587"), "dest_masked": mask_account("C9243195063"),
            "score": 0.97, "score_pct": "97 %", "threshold_pct": "41 %",
            "reasons": ["Le solde du compte émetteur a été entièrement vidé (14 260,52 € -> 0 €)",
                        "Opération réalisée de nuit (02:15 UTC)"],
            "history": "12 opération(s) antérieure(s) sur la période, montant moyen 85,30 €, 4 bénéficiaire(s) distinct(s)"}


def test_formatage_francais():
    assert fmt_amount(14260.5) == "14 260,50 €"
    assert fmt_date(dt.datetime(2026, 11, 3, 2, 15)) == "mardi 3 novembre 2026 à 02:15 (UTC)"


def test_pseudonymisation_des_comptes():
    assert mask_account("C3923580587") == "C******0587"
    assert "3923" not in mask_account("C3923580587")


def test_gabarits_conformes_aux_garde_fous(facts):
    email = prompts.template_email(facts, BANK)
    assert email_issues(email, BANK) == []
    assert advisor_issues(prompts.template_advisor(facts), facts) == []


@pytest.mark.parametrize("bad", [
    "Objet : Alerte\nMadame, Monsieur,\nMerci de nous communiquer votre mot de passe pour débloquer l'opération "
    "dans votre application. " + "texte " * 60,
    "Objet : Alerte\nMadame, Monsieur,\nCliquez sur https://banque-secure.com pour valider dans l'application. "
    + "texte " * 60,
    "Objet : Alerte\nMadame, Monsieur,\nNotre modèle a calculé un score de 0,97. Validez dans l'application. "
    + "texte " * 60,
    "Objet : Alerte\nMadame, Monsieur,\nAppelez le 01 23 45 67 89 depuis votre application. " + "texte " * 60,
])
def test_garde_fous_detectent_les_emails_dangereux(bad):
    assert email_issues(bad, BANK)


def test_rappel_de_securite_negatif_autorise():
    text = ("Objet : Vérification\nMadame, Monsieur,\nVeuillez confirmer l'opération dans votre application. "
            "Nous ne vous demanderons jamais votre mot de passe ni vos codes. " + "Merci. " * 50)
    assert "demande d'informations confidentielles" not in email_issues(text, BANK)


def test_ancrage_des_chiffres(facts):
    assert grounding_score("Un virement de 14 260,52 € a eu lieu à 02:15.", facts) == 1.0
    assert grounding_score("Un virement de 99 999 € a eu lieu.", facts) == 0.0


def test_lisibilite_et_evaluation(facts):
    assert 0 < flesch_fr("Le client a fait un virement. Il est rentré chez lui.") <= 207
    ev = evaluate(prompts.template_advisor(facts), prompts.template_email(facts, BANK), facts, BANK)
    assert ev["email_guardrails_ok"] and ev["advisor_checks_ok"]
    assert ev["advisor_grounding"] == 1.0
