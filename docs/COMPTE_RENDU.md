# Compte rendu – Plateforme Big Data & IA générative de détection de fraude

Titre RNCP40875 « Expert en ingénierie des données » – Bloc 1 · 23 novembre 2026

## Synthèse

Le projet livre une plateforme complète, déployée par Docker Compose, qui va du flux Kafka jusqu'à l'email client rédigé par l'IA ; lors de l'essai de validation, le modèle retenu détecte 91 % des fraudes de la période test avec 0,1 % de fausses alertes.

| Étape | Résultat clé (essai de validation) |
| --- | --- |
| Partie 1 – Kafka → Spark Streaming → HDFS | 49 992 transactions sur 50 332 messages : 188 rejets mis en quarantaine, 152 doublons supprimés, 0 perte |
| Partie 2 – Data Lab et Gephi | Graphe de 4 775 comptes et 43 997 flux ; les 15 premiers hubs du réseau de virements sont tous des comptes frauduleux |
| Partie 3 – Spark MLlib | Random Forest : AUC-PR 0,949, rappel 91,3 %, précision 80,8 % (régression logistique : 0,859 / 63,0 % / 90,6 %) |
| Partie 4 – Agent IA | Explication conseiller + email client par alerte, contrôlés par garde-fous ; LLM local Llama 3.2 |
| Bases et API | PostgreSQL normalisé (486 req/s, 0 erreur), MongoDB validé, API avec clés, rôles et quotas |

**Exécution.** L'utilisateur démarre le cluster lui-même, puis lance le script unique, sans paramètre :

```bash
docker compose up -d     # 1er lancement : construction des images
./run.sh                 # pipeline complet, résultats dans output/
```

Prérequis : Docker avec Compose v2, 8 Go de RAM alloués à Docker (12 conseillés), bash (Linux, macOS ou WSL2). Le détail des interfaces web est dans `docs/README.md`.

## 1. Contexte, objectifs et données

La plateforme traite un flux de transactions bancaires en temps réel, détecte la fraude par apprentissage automatique, révèle les réseaux de mules par l'analyse de graphe et rédige automatiquement les explications et les emails clients. Elle répond au sujet « Architecture Big Data & IA générative pour la détection de fraude » (évaluation certificative du Bloc 1).

**Besoin métier.** Une néobanque doit bloquer rapidement les opérations frauduleuses, comprendre les réseaux qui les organisent et prévenir ses clients sans les alarmer. Les objectifs techniques découlent de ce besoin :

1. Ingestion d'un flux transactionnel JSON (Kafka) et persistance fiable dans un Data Lake (HDFS, Parquet).
2. Indicateurs temps réel : volume par minute et montant total par type d'opération.
3. Data Lab NoSQL (MongoDB) modélisant les comptes (nœuds) et les flux (arêtes), export vers Gephi.
4. Modèles Spark MLlib prédisant `isFraud`, comparés sur l'AUC, la matrice de confusion et le rappel.
5. Agent d'IA générative expliquant chaque alerte au conseiller et rédigeant l'email au client.

**Données.** Le jeu PaySim (Kaggle) exige une authentification : il ne peut pas être téléchargé par un script. Le projet inclut donc un simulateur reproductible (graine 42) qui produit le même schéma que PaySim : `step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig, nameDest, oldbalanceDest, newbalanceDest, isFraud, isFlaggedFraud`, plus un horodatage et un identifiant unique. Déposer le vrai CSV dans `data/paysim/paysim.csv` suffit pour qu'il remplace le simulateur.

| Paramètre de simulation | Valeur |
| --- | --- |
| Transactions propres | 49 992 sur 3 jours simulés |
| Comptes | 4 000 clients, 600 commerçants, 150 agents, 4 réseaux de 6 mules + 1 collecteur |
| Fraudes (`isFraud = 1`) | 478, soit 0,96 % (PaySim : 0,13 %) |
| Bruit injecté dans le flux | 152 rejeux (doublons) et 188 messages défectueux |
| Répartition des types | PAYMENT 35 %, CASH\_OUT 34 %, CASH\_IN 21 %, TRANSFER 9 %, DEBIT 2 % |

**Scénarios de fraude simulés.** (A) Prise de contrôle : le compte de la victime est vidé par virement vers une mule, qui retire les fonds puis en reverse une partie à un collecteur ; 25 % de ces fraudes sont « camouflées » (de jour, solde non vidé entièrement). (B) Rafale nocturne : 3 à 6 virements rapprochés vers plusieurs mules. Le simulateur ajoute aussi du bruit légitime (3 % de gros virements, opérations de nuit, incohérences de solde à la PaySim) pour que la détection ne soit pas triviale.

## 2. Architecture technique

Le cluster compte 11 services Docker Compose sur un réseau privé `fraudnet` ; l'utilisateur le démarre avec `docker compose up -d`, puis `./run.sh` exécute tout le pipeline sans paramètre ni démarrage de conteneur.

```mermaid
flowchart LR
    P[Producteur<br/>simulateur PaySim] -->|JSON| K[Kafka<br/>topic transactions]
    K --> S[Spark Structured<br/>Streaming]
    S -->|Parquet| H[(HDFS Data Lake<br/>raw / quarantine /<br/>curated / models)]
    S -->|métriques temps réel| M[(MongoDB<br/>Data Lab)]
    H --> B[Spark batch<br/>audit, compaction, graphe]
    B --> M
    B --> PG[(PostgreSQL<br/>référentiel 3FN)]
    H -->|curated| ML[Spark MLlib<br/>LR vs Random Forest]
    ML -->|alertes + motifs| M
    ML --> PG
    M --> A[Agent IA]
    A <--> O[Ollama<br/>Llama 3.2]
    A --> M
    A --> PG
    M -->|GEXF / CSV| G[Gephi]
    M --> API[API REST<br/>FastAPI]
    PG --> API
```

Les trois traitements Spark forment le cœur du pipeline : le streaming alimente HDFS et les métriques, le batch construit le Data Lab, MLlib produit les alertes que l'agent IA explique.

| Service | Image | Rôle | Justification du choix |
| --- | --- | --- | --- |
| zookeeper, kafka | confluentinc/cp-\* 7.6.1 | Ingestion, topic `transactions` (3 partitions) | Journal distribué rejouable, découple producteurs et consommateurs, standard du streaming |
| namenode, datanode | bde2020/hadoop 3.2.1 | Data Lake HDFS | Stockage distribué tolérant aux pannes, lu nativement par Spark |
| spark-master, spark-worker | Image du projet (apache/spark 3.5.7 + Python) | Streaming, batch, MLlib | Un seul moteur pour le temps réel, le batch et le ML ; worker réplicable |
| mongodb (+ mongo-express) | mongo 7.0 | Data Lab : métriques, graphe, alertes, textes IA | Documents semi-structurés (listes de motifs, structures imbriquées), schéma souple, index secondaires |
| postgres | postgres 16 | Référentiel relationnel normalisé | Intégrité référentielle, SQL pour les conseillers et le reporting |
| ollama | ollama/ollama | LLM local (Llama 3.2 1B) | Données bancaires traitées sans sortie vers un tiers ; GPT-4o en option |
| api | Image du projet (FastAPI) | Exposition sécurisée des résultats | Standard OpenAPI, clés d'API, rôles, quotas |

**Pourquoi MongoDB plutôt que Cassandra.** Les résultats d'analyse sont lus par critères variés (score, compte source, communauté) et contiennent des tableaux imbriqués ; MongoDB les indexe et les filtre sans modéliser une table par requête. Cassandra serait préférable pour des écritures massives à clé connue (séries temporelles à très fort débit), ce qui n'est pas le profil du Data Lab.

**Pourquoi une base relationnelle en plus.** Le référentiel des comptes et transactions est structuré et soumis à des règles d'intégrité (clés étrangères, contrôles de montant) que le Bloc 1 demande de démontrer (C1.1). PostgreSQL sert aussi l'historique du compte à l'agent IA.

**Organisation du dépôt.** À la racine : `docker-compose.yml` et `run.sh` uniquement ; tout le reste est rangé dans des dossiers (`config/`, `docker/`, `producer/`, `spark/`, `gephi/`, `genai/`, `api/`, `db/`, `scripts/`, `tests/`, `data/`, `docs/`, `output/`).

**Orchestration (`run.sh`).** Le script vérifie que les 10 services requis tournent (sinon il demande de lancer `docker compose up -d` et s'arrête), attend qu'ils soient prêts (Kafka, HDFS hors safe mode, worker Spark enregistré, bases accessibles), remet les stockages à zéro pour une exécution reproductible, lance les tests unitaires, puis les quatre parties, les tests de charge et la synthèse. Chaque étape est journalisée dans `output/logs/`.

## 3. Partie 1 – Collecte et analyse de flux (Kafka → Spark Streaming → HDFS)

Les 50 332 messages publiés aboutissent à exactement 49 992 transactions uniques sur HDFS : les 188 messages défectueux sont mis en quarantaine avec leur motif et les 152 rejeux sont éliminés, sans aucune perte.

**Collecte (`producer/producer.py`).** Le producteur Kafka publie le flux JSON à débit contrôlé (1 000 messages/s par paquets de 100 ms). La clé de message est le compte émetteur : les opérations d'un même compte restent ordonnées dans une même partition. `acks=all`, les tentatives automatiques et la compression gzip garantissent la livraison. En fin d'envoi, un marqueur `output/.producer_done` signale la fin du flux.

**Streaming (`spark/streaming_job.py`).** Spark Structured Streaming lit le topic depuis l'offset le plus ancien, avec un schéma explicite (aucune inférence), par micro-batchs de 5 secondes limités à 5 000 messages. Quatre requêtes tournent en parallèle :

| Requête | Traitement | Destination | Mode |
| --- | --- | --- | --- |
| `datalake_raw` | Parsing, typage, normalisation, déduplication | HDFS `/datalake/raw/transactions`, Parquet Snappy partitionné par `event_date` | append |
| `quarantine` | Lignes rejetées + motif + lignage Kafka | HDFS `/datalake/quarantine` (JSON) | append |
| `metrics_minute` | Fenêtre d'1 min : nombre, montant total/moyen/max, fraudes | MongoDB `stream_metrics_minute` | update (upsert) |
| `metrics_by_type` | Montant total, nombre et fraudes par type | MongoDB `stream_metrics_by_type` | complete |

**Nettoyage et typage.** Les champs sont convertis (montants en double arrondis à 2 décimales, horodatage en `timestamp`), les types mis en majuscules, les soldes absents remplacés par 0 (convention PaySim). Chaque ligne reçoit un motif de rejet éventuel : JSON invalide, horodatage invalide, montant manquant ou non positif, type inconnu, compte manquant, émetteur égal au destinataire. Les colonnes de lignage (topic, partition, offset, heure d'ingestion) assurent la traçabilité jusqu'à la base relationnelle.

**Déduplication et watermark.** Kafka garantit une livraison « au moins une fois » : un rejeu porte le même identifiant et le même horodatage. La déduplication sur ce couple, avec un watermark, purge l'état dès que le temps événementiel le dépasse. Le temps simulé étant accéléré (3 jours rejoués en une minute), le watermark est fixé à 6 heures pour qu'aucun décalage entre partitions ne fasse écarter une transaction : 0 ligne écartée lors des essais.

**Arrêt propre.** Dès le marqueur de fin détecté, `processAllAvailable()` consomme tout ce qui reste dans le topic avant l'arrêt ; un délai d'inactivité (120 s) et une durée maximale (20 min) évitent tout blocage.

**Résultats (essai de validation).**

| Indicateur | Valeur |
| --- | --- |
| Transactions écrites dans la zone raw | 49 992 (complétude 100 %, 0 doublon) |
| Messages en quarantaine | 188 (6 motifs, de 25 à 38 chacun) |
| Volume par minute | 4 106 fenêtres, 12 transactions par minute en moyenne |
| Débit de traitement moyen / maximal | 1 986 / 2 973 lignes/s (Spark local, 2 cœurs) |
| Latence d'un micro-batch p50 / p95 | 2,0 s / 7,5 s |
| Cohérence métriques temps réel / données batch | écart de 0 transaction et 0,00 € sur les 5 types |

Chaque micro-batch est enregistré dans `pipeline_metrics` (lignes, débit, durée, taille de l'état) : ce sont les indicateurs de latence, de capacité et de vitesse demandés par le critère C1.3.

## 4. Partie 2 – Extraction, Data Lab et analyse de réseau (Gephi)

Sur le réseau des virements entre clients, les 15 comptes au plus fort degré entrant sont tous impliqués dans une fraude avérée (15/15), alors que ce classement n'utilise aucune étiquette de fraude : la structure du graphe suffit à repérer les mules.

**Pipeline HDFS → Data Lab (`spark/datalab_job.py`).**

1. *Audit qualité* de la zone raw (lignes, identifiants distincts, montants non positifs, valeurs nulles, taux de fraude, complétude par rapport au producteur), stocké dans `data_quality`.
2. *Compaction raw → curated* : les 64 petits fichiers du streaming deviennent 4 fichiers Parquet triés par date (3,2 → 2,4 Mo), ce qui accélère toutes les lectures en aval.
3. *Modélisation graphe* : un nœud par compte (4 775), une arête par couple émetteur → bénéficiaire (43 997), agrégée : nombre d'opérations, montant total et maximal, nombre de virements et de retraits, nombre de fraudes, types, première et dernière date.
4. *Écriture distribuée dans MongoDB* : chaque executor Spark écrit sa partition par lots de 1 000 upserts indexés par `_id` (relancer le job ne crée aucun doublon) ; 3 secondes pour le graphe complet.
5. *Chargement du référentiel PostgreSQL* (comptes puis transactions, JDBC par lots de 5 000) : 49 992 lignes en 4,5 s, soit environ 11 000 lignes/s.

**Export vers Gephi (`gephi/export_gephi.py`).** Le script lit les collections `graph_nodes` et `graph_edges` de MongoDB et produit trois vues, chacune en GEXF (ouverture directe) et en CSV Nodes/Edges (laboratoire de données). Il pré-calcule les indicateurs de Gephi avec networkx (degrés, PageRank pondéré par les montants, communautés de Louvain et modularité), ce qui permet de contrôler les résultats obtenus dans Gephi. La procédure pas à pas est dans `docs/GUIDE_GEPHI.md`.

| Vue | Contenu | Nœuds | Arêtes | Communautés | Modularité |
| --- | --- | --- | --- | --- | --- |
| `full` | Tous les flux | 4 775 | 43 997 | 25 | 0,21 |
| `transfers` | Virements client → client, sans étiquette | 3 344 | 3 713 | 202 | 0,87 |
| `suspect` | Flux frauduleux avérés (vue d'enquête) | 251 | 388 | 7 | 0,55 |

**Lecture du réseau.** Le graphe complet est dominé par les agents de retrait, légitimes, qui reçoivent des milliers de CASH\_OUT : sa modularité est faible (0,21). Restreint aux virements entre clients, le réseau se fragmente en 202 petites communautés d'amis et de bénéficiaires habituels (modularité 0,87). Les mules s'y détachent nettement : chacune reçoit les fonds de 8 à 20 émetteurs distincts et ne les reverse qu'à un seul compte, le collecteur de son réseau.

| Rang | Compte (hub) | Degré entrant (virements) | Degré sortant | Montant reçu | Opérations frauduleuses |
| --- | --- | --- | --- | --- | --- |
| 1 | C4308760580 | 20 | 1 | 221 390 € | 37 |
| 2 | C7380405477 | 16 | 1 | 281 466 € | 35 |
| 3 | C9115175553 | 15 | 1 | 242 358 € | 38 |
| 4 | C2438296830 | 14 | 1 | 283 564 € | 26 |
| 5 | C1391067101 | 14 | 1 | 211 036 € | 22 |

Une règle sans étiquette appliquée dans Spark (au moins 4 émetteurs de virements distincts et au moins 50 % des fonds redistribués) signale 49 comptes « hubs structurels », une liste courte à transmettre aux analystes.

**Captures Gephi.** Les captures se réalisent dans Gephi, logiciel client hors conteneur, à partir de `output/gephi/transfers.gexf` (Modularité → couleur, Degré entrant → taille, ForceAtlas 2). En attendant ces captures, le pipeline génère des aperçus automatiques, reproduits ci-dessous.

![Réseau de virements : les 15 plus forts degrés entrants](images/apercu_hubs_virements.png)

*Aperçu automatique (networkx) : chaque grand nœud étiqueté est une mule qui reçoit les virements de nombreuses victimes. La capture Gephi (ForceAtlas 2, couleur par modularité) le remplacera dans la version de soutenance.*

## 5. Partie 3 – Modélisation IA (Spark MLlib)

Le Random Forest est retenu : sur la période de test la plus récente, il détecte 42 fraudes sur 46 (rappel 91,3 %) avec 10 fausses alertes sur 9 974 opérations légitimes, contre 29 fraudes détectées pour la régression logistique.

**Feature engineering (`spark/features.py`).** 21 variables numériques et le type d'opération, calculées par fenêtres Spark SQL qui ne regardent que le passé de chaque transaction (aucune fuite du futur, vérifié par les tests unitaires) :

| Famille | Variables |
| --- | --- |
| Écart à la moyenne du compte | ratio log du montant à la moyenne des opérations antérieures, z-score, nombre d'opérations antérieures |
| Fréquence horaire et vélocité | opérations de l'émetteur sur 1 h, montant émis sur 24 h, délai depuis l'opération précédente |
| Profil du bénéficiaire | opérations reçues sur 24 h, émetteurs distincts sur 24 h, nouveau bénéficiaire, commerçant |
| Soldes | part du solde engagée, solde vidé, incohérences de solde émetteur et bénéficiaire, solde initial |
| Temporalité et règles | heure, opération nocturne, règle métier existante `isFlaggedFraud` (> 200 000 €) |

**Protocole.** Découpage *temporel* : apprentissage sur les 80 premiers pourcents du temps (39 972 opérations), test sur les 20 derniers (10 020 opérations dont 46 fraudes), comme en production où l'on prédit le futur. L'apprentissage est lui-même scindé en ajustement (32 179) et validation (7 793). Le déséquilibre (1,1 % de fraudes) est traité par pondération des classes : poids 45,3 pour une fraude, 0,51 pour une opération légitime. Les hyperparamètres et le seuil de décision sont choisis sur la validation uniquement ; le seuil maximise le F2, qui compte le rappel deux fois plus que la précision.

| Modèle | Grille testée | Retenu | AUC-PR validation |
| --- | --- | --- | --- |
| Régression logistique (standardisation + one-hot) | regParam 0,001 / 0,01 / 0,1 | regParam 0,001 | 0,928 |
| Random Forest | 60 ou 120 arbres × profondeur 6 ou 10 | 120 arbres, profondeur 10 | 0,986 |

**Résultats sur la période de test (essai de validation).**

| Indicateur | Régression logistique | Random Forest (retenu) |
| --- | --- | --- |
| AUC-ROC | 0,9986 | 0,9997 |
| AUC-PR (précision moyenne) | 0,859 | 0,949 |
| Seuil optimisé (F2) | 0,976 | 0,382 |
| Vrais positifs / faux négatifs | 29 / 17 | 42 / 4 |
| Faux positifs / vrais négatifs | 3 / 9 971 | 10 / 9 964 |
| Rappel | 63,0 % | 91,3 % |
| Précision | 90,6 % | 80,8 % |
| F2 | 0,671 | 0,890 |
| Entraînement (meilleur candidat) | 7,6 s | 6,4 s |
| Débit de scoring | \~11 900 lignes/s | \~9 500 lignes/s |
| Taille du modèle | 27 coefficients | 10 392 nœuds |

![Courbes ROC et précision-rappel](images/courbes_roc_pr.png)

![Matrices de confusion](images/matrices_confusion.png)

![Importance des variables du Random Forest](images/importance_random_forest.png)

**Analyse.** Les deux modèles séparent très bien les classes (AUC-ROC supérieure à 0,998), mais l'AUC-ROC est trompeuse à 1 % de fraudes : l'AUC-PR, plus exigeante, met le Random Forest nettement devant (0,949 contre 0,859). La régression logistique est surtout instable au seuil : optimisé à 0,976 sur la validation, il ne repère plus que 63 % des fraudes sur la période suivante, alors qu'au seuil 0,5 elle en repérait 91 % au prix de 45 fausses alertes. Le Random Forest capte les interactions non linéaires (un gros montant n'est suspect que s'il vide le compte vers un bénéficiaire nouveau) et garde un rappel de 89 à 91 % quel que soit le seuil. Les AUC calculées par `BinaryClassificationEvaluator` de Spark concordent avec le calcul exact du projet (0,9487 contre 0,9492).

**Variables les plus influentes (Random Forest).** Part du solde engagée (35 %), montant émis sur 24 h (16 %), montant (14 %), type d'opération (10 %), puis incohérence de solde du bénéficiaire, heure et opération nocturne. Ce sont les signaux métier attendus d'une prise de contrôle de compte.

**Éco-responsabilité.** Les 7 entraînements de la grille durent 33 s au total sur 2 cœurs. Le Random Forest coûte peu plus que la régression logistique à l'entraînement mais détecte 13 fraudes de plus sur 46 : le surcoût est justifié. La grille est volontairement réduite et la profondeur bornée à 10 pour limiter le calcul et le surapprentissage.

**Publication.** Les deux pipelines sont sauvegardés sur HDFS (`/datalake/models`), versionnés dans la table `ml_models`. Les 20 040 prédictions de test vont dans `fraud_predictions` ; les 52 opérations au-dessus du seuil deviennent des alertes (PostgreSQL et MongoDB) avec leurs motifs de risque lisibles (solde vidé, montant N fois supérieur à la moyenne, rafale, bénéficiaire collecteur...).

## 6. Partie 4 – Agent IA et génération de réponses (IA générative)

Pour chaque alerte émise par le modèle Spark, l'agent produit une explication pour le conseiller et un email au client, puis les soumet à des contrôles automatiques avant publication ; aucun email ne part s'il demande un code, contient un lien ou cite un chiffre absent des faits.

**Modèle.** Llama 3.2 1B servi en local par Ollama (téléchargé par `run.sh` au premier passage, environ 1,3 Go) : les données bancaires ne quittent pas l'infrastructure, ce qui simplifie la conformité RGPD. GPT-4o est activable par configuration (`provider = openai` et `OPENAI_API_KEY`). Température 0,3 et graine fixe : des textes stables et factuels plutôt que créatifs. Le modèle 1B est choisi pour tourner sur un portable sans GPU ; `llama3.1:8b` donne un français plus soigné si la machine le permet (une ligne de `config.ini`).

**Déroulement de l'agent (`genai/fraud_agent.py`).**

1. *Récupérer* : métadonnées de l'alerte et motifs du score dans MongoDB (`fraud_alerts`), historique du compte émetteur dans PostgreSQL (nombre d'opérations antérieures, montant moyen, bénéficiaires distincts).
2. *Expliquer* : prompt système « analyste anti-fraude », 120 à 180 mots, trois paragraphes (ce qui s'est passé, pourquoi c'est suspect, action recommandée), interdiction d'inventer un chiffre.
3. *Rédiger* : prompt « service sécurité », vouvoiement, ton rassurant, invitation à valider ou refuser dans l'application officielle, rappel que la banque ne demande jamais de code.
4. *Contrôler* : garde-fous par règles sur l'email ; en cas d'échec, nouvelle tentative guidée par la liste des problèmes, puis repli sur un gabarit validé si le texte reste non conforme.
5. *Évaluer et tracer* : métriques de qualité, stockage dans MongoDB (`fraud_explanations`) et PostgreSQL (`fraud_alerts`), fichier Markdown par alerte dans `output/genai/`.

**Garde-fous de l'email.** Refus de toute phrase qui demande un mot de passe, un code, un identifiant ou un numéro de carte sans négation (« nous ne vous demanderons jamais vos codes » reste autorisé) ; aucun lien, aucun numéro de téléphone, aucun détail technique (score, modèle) ; présence de l'objet, de la formule d'appel et de l'invitation à utiliser l'application ; longueur de 60 à 260 mots. Les comptes sont masqués (`C******3558`) : seuls la lettre de type et les 4 derniers chiffres apparaissent.

**Métriques d'évaluation.**

| Métrique | Ce qu'elle vérifie |
| --- | --- |
| Conformité aux garde-fous | Part des emails sans contenu interdit et avec les éléments obligatoires |
| Ancrage des chiffres | Part des nombres du texte présents dans les faits fournis (détecteur d'hallucination) |
| Couverture des motifs | Part des 3 premiers motifs repris dans l'explication |
| Lisibilité (Kandel-Moles) | Adaptation française de l'indice de Flesch |
| Latence et jetons | Coût de génération par alerte |

**Exemple (alerte TX00043543, essai de validation).** Virement de 61 965,79 € le mercredi 4 novembre 2026 à 17:21 (UTC), vers le hub n° 5 du réseau de virements. Motifs calculés par Spark : montant 114,2 fois supérieur à la moyenne du compte (541,57 €), 93 % du solde engagé, bénéficiaire ayant reçu les fonds de 6 comptes en 24 h, premier virement vers ce bénéficiaire. Email produit :

```text
Objet : Confirmation d'une opération sur votre compte C******3558

Madame, Monsieur,

Par mesure de précaution, nous avons mis en attente un virement de 61 965,79 € demandé le mercredi 4 novembre 2026 à 17:21 (UTC) depuis votre compte C******3558, car il ne correspond pas à vos habitudes.

Pour le confirmer ou le refuser, ouvrez simplement votre application mobile habituelle : la demande de validation vous y attend dans la rubrique « Sécurité ». Si vous n'êtes pas à l'origine de cette opération, refusez-la : vos fonds resteront protégés.

Nous vous rappelons que nous ne vous demanderons jamais vos codes confidentiels, ni par email, ni par SMS, ni par téléphone.

Nous vous remercions de votre vigilance.

Le Service Sécurité de Banque Démo FinTech
```

Cet exemple provient du **gabarit de secours** : l'essai de validation a été mené sans serveur Ollama, et l'agent a basculé automatiquement sur les gabarits (3 alertes, 100 % de conformité, ancrage 100 %, lisibilité 41 à 45). Les textes générés par Llama 3.2 et leurs métriques sont produits par `run.sh` dans le cluster Docker (`output/genai/`) et sont à intégrer à la démonstration.

## 7. Stockages et API : modèles, accès et tests de charge

Les trois stockages se complètent : HDFS conserve l'historique brut et nettoyé au moindre coût, PostgreSQL garantit l'intégrité du référentiel, MongoDB sert les résultats d'analyse ; l'API les expose avec authentification, rôles et quotas.

**Data Lake HDFS (C1.3).** Organisation en zones : `raw` (sortie du streaming, partitionnée par date), `quarantine` (rejets et motifs), `curated` (compactée, triée), `checkpoints` (reprise du streaming), `models` (modèles versionnés). Parquet + Snappy : format colonne compressé, lecture sélective des colonnes et des partitions. Blocs de 128 Mo ; facteur de réplication 1 avec un seul DataNode de démonstration, 3 en production.

**Référentiel PostgreSQL (C1.1), en 3e forme normale (`db/postgres/01_schema.sql`).**

| Table | Clé | Contraintes et index |
| --- | --- | --- |
| `account_types`, `transaction_types` | code | Référentiels isolés (libellé, sens du débit) |
| `accounts` | account\_id | FK vers le type, format `^[CM][0-9]+$`, cohérence des dates |
| `transactions` | transaction\_id | FK comptes et type, montant > 0, émetteur ≠ destinataire, lignage Kafka ; index (émetteur, date), (bénéficiaire, date), date, type |
| `ml_models` | model\_id | Version unique par modèle, seuil, métriques, emplacement HDFS, modèle actif |
| `fraud_predictions` | (transaction\_id, model\_id) | Score entre 0 et 1 ; cascade à la suppression |
| `fraud_alerts` | alert\_id | Une alerte par transaction, statut contrôlé (OUVERTE, EN\_COURS, CONFIRMEE, REJETEE), textes IA |

Trois vues servent les usages courants : `v_account_activity` (profil d'un compte), `v_alert_details` (alerte + transaction + modèle), `v_daily_type_summary` (reporting).

**Data Lab MongoDB (C1.2).** 12 collections : métriques temps réel, suivi des micro-batchs et des exécutions, qualité, graphe (nœuds, arêtes, hubs, communautés), métriques des modèles, alertes, explications IA. Les collections critiques (`fraud_alerts`, `graph_edges`) ont un schéma de validation JSON ; les index suivent les requêtes de l'API et de l'export Gephi.

**Comptes et moindre privilège.** MongoDB : un compte applicatif en lecture-écriture et un compte API en lecture seule, créés par `db/mongo/init-mongo.js`. PostgreSQL : un rôle `api_reader` limité à `SELECT` (`db/postgres/02_roles.sh`), droit de création retiré au rôle public.

**API REST (C2.1, `api/main.py`).** FastAPI, versionnée (`/api/v1`), documentation OpenAPI interactive sur `/docs`, paramètres validés (expressions régulières sur les identifiants, bornes de pagination).

| Rôle | Quota | Ressources accessibles |
| --- | --- | --- |
| partner | 30 requêtes/min | Indicateurs agrégés (métriques temps réel, exécutions) |
| analyst | 120 requêtes/min | + alertes et explications IA, comptes, graphe, modèles |
| admin | 1 000 requêtes/min | Tout |

Authentification par en-tête `X-API-Key` (401 sinon), autorisation par rôle (403), quota par fenêtre glissante d'une minute (429 + `Retry-After`), en-têtes `X-RateLimit-Limit` et `X-RateLimit-Remaining` sur chaque réponse. La vérité terrain (`ground_truth`) n'est jamais exposée.

**Tests de charge et d'intégrité (`scripts/load_test.py`).** Essai de validation sur PostgreSQL 16 avec les 49 992 transactions :

| Requête (100 exécutions chacune) | p50 | p95 |
| --- | --- | --- |
| Lecture d'une transaction par clé | 0,09 ms | 0,12 ms |
| Historique d'un compte (index utilisé, vérifié par `EXPLAIN`) | 0,15 ms | 0,30 ms |
| Profil d'activité d'un compte (vue) | 0,24 ms | 0,49 ms |
| Détail des 20 alertes les plus risquées (jointure 4 tables) | 0,46 ms | 0,80 ms |
| Synthèse journalière par type (agrégat complet) | 17,6 ms | 25,3 ms |

Charge mixte : 2 000 requêtes, 8 clients concurrents, 486 requêtes/s, 0 erreur. Intégrité : 0 transaction orpheline, 0 doublon, et les totaux par type calculés en streaming (MongoDB) sont identiques à ceux chargés en batch (PostgreSQL). Sécurité de l'API : 401 sans clé et avec une clé invalide, 403 pour un partenaire sur les alertes, 429 au-delà de 30 requêtes/min. Les latences MongoDB et API de l'essai local ne sont pas significatives (base simulée en mémoire) ; `run.sh` les mesure dans le cluster et les écrit dans `output/perf/load_test.json`.

## 8. Qualité, sécurité, performance et résilience

La plateforme est reproductible et idempotente : chaque exécution de `run.sh` repart d'un état propre, et relancer un job ne crée jamais de doublon (upserts par identifiant, écriture en mode overwrite des zones calculées).

**Qualité des données.** Validation à trois niveaux : au producteur (même règle que Spark), au streaming (motif de rejet et quarantaine), puis audit de la zone raw (complétude par rapport au nombre envoyé, unicité, valeurs nulles). Le rapprochement final streaming / batch prouve qu'aucune transaction n'est perdue ni doublée. Les incohérences de solde (2 553 lignes) sont conservées et signalées : elles sont une information métier, pas une erreur technique.

**Tests automatisés.** 52 tests pytest, exécutés par `run.sh` dans le conteneur Spark : simulateur (reproductibilité, schéma, soldes, règle `isFlaggedFraud`), nettoyage du flux (chaque motif de rejet), feature engineering (absence de fuite temporelle), métriques (AUC sur cas connus), garde-fous de l'agent, API (401, 403, 429, pagination). Les tests de l'API s'exécutent là où FastAPI est installé et sont ignorés ailleurs.

**Sécurité et protection des données.**

- Comptes de service séparés et lecture seule pour l'API (MongoDB et PostgreSQL), clés d'API par rôle, quotas.
- Secrets regroupés dans `config/secrets.env`, jamais dans le code ; en production : Docker secrets ou coffre-fort (Vault, gestionnaire du cloud) et rotation.
- Pseudonymisation : numéros de compte masqués dans les textes IA, aucun nom de client, vérité terrain jamais exposée par l'API.
- LLM local par défaut : aucune donnée transactionnelle n'est envoyée à un fournisseur tiers (RGPD, secret bancaire).
- Traçabilité : lignage Kafka (topic, partition, offset, heure d'ingestion) conservé jusqu'à PostgreSQL ; chaque micro-batch et chaque job sont journalisés (`pipeline_metrics`, `pipeline_runs`, `output/logs/`).
- Rétention Kafka limitée à 7 jours ; données d'origine conservées dans la zone raw.

**Indicateurs de performance suivis.** Débit du producteur ; débit, latence (p50/p95) et lignes écartées par le watermark pour chaque micro-batch ; nombre et volume de fichiers avant et après compaction ; durée de chargement MongoDB et PostgreSQL ; temps d'entraînement et de scoring des modèles ; latence des LLM ; latences et débits des bases et de l'API. Ils sont regroupés dans `output/RESULTATS.md` à la fin de chaque exécution.

**Scalabilité.** Le worker Spark n'a ni nom ni port fixes : `docker compose up -d --scale spark-worker=2` ajoute des executors sans autre changement. Le topic Kafka a 3 partitions (3 consommateurs parallèles possibles). Les écritures MongoDB et JDBC sont distribuées par partition Spark. Le débit du simulateur, le volume et le nombre de partitions sont des paramètres de `config.ini`.

**Résilience.** Checkpoints du streaming sur HDFS (reprise exacte après une panne du driver) ; `acks=all` et tentatives côté producteur ; redémarrage automatique des conteneurs (`restart: unless-stopped`) ; vérifications de santé (healthchecks) de Kafka, HDFS, MongoDB, PostgreSQL et de l'API ; modes dégradés explicites (gabarits si le LLM est indisponible, agent sans historique si PostgreSQL ne répond pas). En production : 3 brokers Kafka avec réplication 3, NameNode en haute disponibilité et 3 DataNodes, replica set MongoDB, réplication PostgreSQL.

## 9. Correspondance avec le référentiel du Bloc 1

Chaque compétence du Bloc 1 (C1.1 à C2.4) est couverte par un livrable exécutable et vérifiable ; le tableau indique où trouver la preuve.

| Compétence | Mise en œuvre dans le projet | Preuve |
| --- | --- | --- |
| C1.1 Base relationnelle | Schéma PostgreSQL en 3e forme normale, clés étrangères, contraintes CHECK, index, vues, rôle lecture seule ; tests de charge et d'intégrité | `db/postgres/`, `scripts/load_test.py`, § 7 |
| C1.2 Base NoSQL | MongoDB pour les données semi-structurées (graphe, motifs, textes IA) ; choix justifié face à Cassandra ; validation de schéma, index | `db/mongo/init-mongo.js`, § 2 et 7 |
| C1.3 Data Lake | HDFS en zones raw / quarantine / curated, Parquet Snappy partitionné, lignage, KPI de latence, capacité et vitesse | `spark/streaming_job.py`, `spark/datalab_job.py`, § 3 |
| C1.4 Infrastructure scalable et résiliente | Workers Spark réplicables, partitions Kafka, checkpoints, healthchecks, redémarrage automatique, modes dégradés ; cible de production décrite | `docker-compose.yml`, § 8 |
| C2.1 API | FastAPI versionnée, OpenAPI, clés d'API, rôles, quotas lisibles dans les en-têtes | `api/main.py`, `tests/test_api.py`, § 7 |
| C2.2 Système distribué de streaming | Kafka + Spark Structured Streaming, micro-batchs de 5 s, fenêtres d'1 minute, watermark | `spark/streaming_job.py`, § 3 |
| C2.3 Transformation de données variées | JSON → Parquet typé → graphe documentaire → tables relationnelles → variables ML ; option PaySim réel | `spark/`, `producer/`, § 3 à 5 |
| C2.4 Performance des pipelines | Compaction (64 → 4 fichiers), écritures distribuées par lots, JDBC par lots, cache Spark, indicateurs de transfert, rapprochement qualité | `output/RESULTATS.md`, `pipeline_metrics`, § 4 et 8 |

Les parties 3 et 4 (MLlib, IA générative) exigées par le sujet préparent aussi les compétences du Bloc 2 (C4.2, C4.3, C5.2, C5.3).

## 10. Validation réalisée, limites et perspectives

Tout le code Python et Spark a été exécuté de bout en bout et les 52 tests passent ; en revanche, le cluster Docker lui-même n'a pas pu être démarré dans l'environnement de rédaction, faute d'accès aux registres d'images.

**Ce qui a été vérifié.** Exécution complète des quatre parties avec PySpark 3.5 (mode local), un vrai PostgreSQL 16, MongoDB simulé en mémoire (mongomock) et, pour le flux, une source fichier à la place de Kafka : streaming, compaction, graphe, export Gephi, entraînement et évaluation des modèles, agent IA (mode gabarit), API et tests de charge. Le schéma SQL et le script des rôles ont été exécutés sur PostgreSQL ; `docker compose config` valide le fichier Compose ; `run.sh` a été contrôlé par `bash -n` et ShellCheck. Les chiffres de ce compte rendu proviennent de cet essai.

**Ce qui reste à confirmer au premier `./run.sh` dans Docker.** La lecture Kafka, l'écriture HDFS et l'insertion JDBC n'ont pas pu être exécutées ici ; elles utilisent les connecteurs standards de Spark 3.5.7. Les débits et latences du cluster, la génération par Llama 3.2 et les captures Gephi sont à relever dans `output/` pour la soutenance. Les résultats des modèles devraient être très proches (simulateur et graines identiques), au partitionnement près.

**Limites.**

- Données simulées : les scénarios de fraude sont connus du concepteur, ce qui flatte les métriques ; le taux de fraude (0,96 %) est 7 fois celui de PaySim. Le jeu PaySim réel se branche sans modification du code.
- La période de test ne contient que 46 fraudes : chaque fraude manquée pèse 2,2 points de rappel.
- Un seul broker, un seul DataNode, un seul worker : la résilience est démontrée par la conception, pas par la redondance.
- Le quota de l'API est tenu en mémoire (un seul processus) ; il faudrait Redis pour plusieurs instances.
- Le compte PostgreSQL utilisé par Spark est propriétaire de la base ; un rôle d'écriture dédié serait plus strict.

**Perspectives.** Scoring en temps réel des transactions dans le flux (chargement du modèle HDFS dans le job de streaming), orchestration planifiée (Airflow) et suivi des modèles (MLflow), tableau de bord temps réel branché sur l'API, chiffrement TLS entre services et SASL sur Kafka, validation humaine des emails avant envoi avec retour des conseillers pour réentraîner le modèle.
