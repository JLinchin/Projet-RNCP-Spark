# Plateforme Big Data & IA générative pour la détection de fraude

Projet de validation du **Bloc 1 - « Construire et développer une architecture de données »** du titre RNCP40875
*Expert en ingénierie des données*.

Flux de transactions (format PaySim) → **Kafka** → **Spark Structured Streaming** → Data Lake **HDFS** (Parquet)
→ Data Lab **MongoDB** (graphe) + référentiel **PostgreSQL** → **Gephi** (analyse de réseau)
→ **Spark MLlib** (détection de fraude) → **agent IA générative** (Llama 3 via Ollama) → **API REST** sécurisée.

## Démarrage rapide

```bash
# 1. Démarrer le cluster (à faire par l'utilisateur, une fois)
docker compose up -d            # 1er lancement : construction des images (~5-10 min)

# 2. Exécuter tout le projet (aucun paramètre)
./run.sh                        # ~8-15 min selon la machine (+ téléchargement du modèle LLM au 1er passage)

# 3. Arrêter
docker compose down             # ajouter -v pour supprimer aussi les volumes de données
```

Prérequis : Docker Engine 24+ avec le plugin Compose v2 (ou Docker Desktop), **8 Go de RAM** alloués à Docker
(12 Go conseillés), ~10 Go d'espace disque, bash (Linux, macOS, WSL2 sous Windows).

## Structure du dépôt

| Chemin | Contenu |
|---|---|
| `docker-compose.yml` | Les 11 services du cluster (Kafka, ZooKeeper, HDFS, Spark, MongoDB, PostgreSQL, Ollama, API...) |
| `run.sh` | Orchestration complète du pipeline (ne démarre aucun conteneur) |
| `config/` | `config.ini` (paramètres), `secrets.env` (identifiants de démo), `hadoop.env`, `spark-defaults.conf` |
| `docker/` | Dockerfiles des images Spark et API |
| `producer/` | Simulateur PaySim et producteur Kafka |
| `spark/` | Jobs Spark : streaming (P1), Data Lab (P2), MLlib (P3), feature engineering |
| `gephi/` | Export MongoDB → Gephi (GEXF/CSV) et analyse de réseau |
| `genai/` | Agent IA : explication des alertes et emails clients |
| `api/` | API REST FastAPI (clés d'API, rôles, quotas) |
| `db/` | Initialisation PostgreSQL (schéma normalisé, rôles) et MongoDB (comptes, validation, index) |
| `scripts/` | Vérification des services, remise à zéro, tests de charge, synthèse |
| `tests/` | Tests unitaires pytest (exécutés automatiquement par `run.sh`) |
| `data/paysim/` | Emplacement optionnel du vrai jeu PaySim (Kaggle) |
| `docs/` | Ce fichier, le compte rendu détaillé et le guide Gephi |
| `output/` | Résultats générés (graphiques, fichiers Gephi, emails, métriques) |

## Interfaces

| Service | URL | Accès |
|---|---|---|
| HDFS NameNode | http://localhost:9870 | - |
| Spark Master | http://localhost:8080 | - |
| Mongo Express | http://localhost:8081 | `admin` / `Express2026` |
| API (Swagger) | http://localhost:8000/docs | en-tête `X-API-Key` (clés dans `config/secrets.env`) |
| PostgreSQL | localhost:5432 | `fraud_app` / `AppPg2026` (base `frauddb`) |
| MongoDB | localhost:27017 | `fraud_app` / `AppMongo2026` (authSource `frauddb`) |

Exemple d'appel API :

```bash
curl -H "X-API-Key: ana-5b7e19c2a4d6" "http://localhost:8000/api/v1/alerts?limit=5"
```

## Options

* **Données PaySim réelles** : déposer le CSV Kaggle sous `data/paysim/paysim.csv` ; il remplace le simulateur.
* **GPT-4o** : définir `OPENAI_API_KEY` dans `config/secrets.env`, puis `provider = openai` dans `config/config.ini`
  et relancer `docker compose up -d` (prise en compte de la variable).
* **Montée en charge Spark** : `docker compose up -d --scale spark-worker=2`.
* Sans accès au modèle LLM, l'agent bascule automatiquement sur des gabarits validés (le pipeline va toujours au bout).

Le compte rendu complet se trouve dans [`docs/COMPTE_RENDU.md`](COMPTE_RENDU.md), la procédure Gephi dans
[`docs/GUIDE_GEPHI.md`](GUIDE_GEPHI.md).
