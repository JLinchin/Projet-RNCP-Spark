"""Gabarits de prompts (français) et textes de repli de l'agent anti-fraude."""
from __future__ import annotations

SYSTEM_ADVISOR = """Tu es un analyste expert en lutte contre la fraude dans une banque française.
Tu expliques les alertes produites par le système de détection à des conseillers bancaires qui ne sont pas spécialistes.
Règles :
- Appuie-toi UNIQUEMENT sur les faits fournis ; n'invente aucun chiffre, aucune date, aucune information.
- Langage clair et concret, sans jargon technique (ne parle pas de "modèle", "variable", "algorithme").
- Réponds en français, en 120 à 180 mots, sans titre.
- Structure en trois paragraphes courts : 1) ce qui s'est passé ; 2) pourquoi l'opération est suspecte (3 raisons au plus) ; 3) l'action recommandée au conseiller."""

USER_ADVISOR = """Alerte de fraude à expliquer au conseiller bancaire :
- Référence de l'opération : {transaction_id}
- Date : {date}
- Opération : {type_label} de {amount} depuis le compte {orig_masked} vers le compte {dest_masked}
- Niveau de risque estimé : {score_pct} (une alerte est levée à partir de {threshold_pct})
- Signaux détectés :
{reasons_bullets}
- Historique du compte émetteur : {history}

Rédige l'explication destinée au conseiller."""

SYSTEM_EMAIL = """Tu rédiges les emails du Service Sécurité de {bank_name} destinés aux clients.
Objectif : informer le client qu'une opération inhabituelle a été mise en attente par précaution et lui demander de la confirmer ou de la refuser depuis son application mobile officielle.
Règles impératives :
- Ton rassurant, courtois et professionnel ; vouvoiement.
- Ne demande JAMAIS de mot de passe, de code, d'identifiant, de numéro de carte ni de coordonnées bancaires.
- N'inclus AUCUN lien internet ni numéro de téléphone : le client doit ouvrir lui-même son application.
- Ne mentionne ni score, ni modèle, ni détail technique de la détection.
- Rappelle que la banque ne demande jamais les codes confidentiels de ses clients.
- 100 à 160 mots, en français. Première ligne : "Objet : ..." puis "Madame, Monsieur,"."""

USER_EMAIL = """Informations sur l'opération :
- Date : {date}
- Opération : {type_label} de {amount}
- Compte concerné : {orig_masked}
- Bénéficiaire : {dest_masked}

Rédige l'email au client. Termine par la signature : "Le Service Sécurité de {bank_name}"."""

RETRY_EMAIL = """Ta proposition ne respecte pas les règles de sécurité ({issues}).
Réécris l'email en respectant strictement toutes les règles."""


def template_advisor(f: dict) -> str:
    reasons = f["reasons"][:3]
    lines = "\n".join(f"- {r}" for r in reasons)
    return (
        f"Le {f['date']}, un {f['type_label']} de {f['amount']} a été émis depuis le compte {f['orig_masked']} "
        f"vers le compte {f['dest_masked']}. Le système de détection lui attribue un niveau de risque de "
        f"{f['score_pct']}, au-dessus du seuil d'alerte ({f['threshold_pct']}).\n\n"
        f"Cette opération est jugée suspecte pour les raisons suivantes :\n{lines}\n"
        f"Historique du compte émetteur : {f['history']}.\n\n"
        "Action recommandée : maintenir l'opération en attente, contacter le client par un canal déjà connu "
        "(application ou numéro enregistré au dossier) pour vérifier qu'il en est bien l'auteur, et, en l'absence "
        "de confirmation, bloquer le moyen de paiement et ouvrir un dossier de fraude."
    )


def template_email(f: dict, bank_name: str) -> str:
    return (
        f"Objet : Confirmation d'une opération sur votre compte {f['orig_masked']}\n\n"
        "Madame, Monsieur,\n\n"
        f"Par mesure de précaution, nous avons mis en attente un {f['type_label']} de {f['amount']} "
        f"demandé le {f['date']} depuis votre compte {f['orig_masked']}, car il ne correspond pas à vos habitudes.\n\n"
        "Pour le confirmer ou le refuser, ouvrez simplement votre application mobile habituelle : la demande "
        "de validation vous y attend dans la rubrique « Sécurité ». Si vous n'êtes pas à l'origine de cette "
        "opération, refusez-la : vos fonds resteront protégés.\n\n"
        "Nous vous rappelons que nous ne vous demanderons jamais vos codes confidentiels, ni par email, "
        "ni par SMS, ni par téléphone.\n\n"
        "Nous vous remercions de votre vigilance.\n\n"
        f"Le Service Sécurité de {bank_name}"
    )
