#!/usr/bin/env bash
set -Eeuo pipefail
export MSYS_NO_PATHCONV=1

cd "$(dirname "${BASH_SOURCE[0]}")"
PROJECT_DIR="$(pwd)"
OUTPUT_DIR="$PROJECT_DIR/output"
LOG_DIR="$OUTPUT_DIR/logs"
START_TS=$(date +%s)
CURRENT_STEP="initialisation"
STREAM_PID=""

if [ -t 1 ]; then
  BOLD=$'\e[1m'; GREEN=$'\e[32m'; YELLOW=$'\e[33m'; RED=$'\e[31m'; BLUE=$'\e[34m'; RESET=$'\e[0m'
else
  BOLD=""; GREEN=""; YELLOW=""; RED=""; BLUE=""; RESET=""
fi

info()  { echo "${BLUE}[run]${RESET} $*"; }
ok()    { echo "${GREEN}[ok]${RESET}  $*"; }
warn()  { echo "${YELLOW}[attention]${RESET} $*"; }
fail()  { echo "${RED}[erreur]${RESET} $*" >&2; }
step()  {
  CURRENT_STEP="$1"
  echo
  echo "${BOLD}=====================================================================${RESET}"
  echo "${BOLD} $1${RESET}"
  echo "${BOLD}=====================================================================${RESET}"
}

on_error() {
  local rc=$?
  fail "Échec pendant l'étape : ${CURRENT_STEP} (code $rc)."
  fail "Journaux détaillés : output/logs/ - état des conteneurs : docker compose ps"
  if [ -n "$STREAM_PID" ] && kill -0 "$STREAM_PID" 2>/dev/null; then kill "$STREAM_PID" 2>/dev/null || true; fi
  exit "$rc"
}
trap on_error ERR

if docker compose version >/dev/null 2>&1; then
  DC=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
  DC=(docker-compose)
else
  fail "Docker Compose est introuvable. Installez Docker Desktop / Docker Engine + plugin compose."
  exit 1
fi

dc_exec()    { "${DC[@]}" exec -T "$@"; }
spark_exec() { dc_exec spark-master "$@"; }
SPARK_SUBMIT=(/opt/spark/bin/spark-submit --master spark://spark-master:7077
              --py-files /opt/project/spark/common.py,/opt/project/spark/features.py)

run_logged() {
  local logfile="$1"; shift
  set +e
  "$@" 2>&1 | tee -a "$logfile" | awk '/\| (INFO|WARNING|ERROR) /{print; fflush()} /^Traceback|^[A-Za-z]*Error:/{print; fflush()}'
  local rc=${PIPESTATUS[0]}
  set -e
  return "$rc"
}

read_ini() {
  awk -F'=' -v s="[$1]" -v k="$2" '
    $0 == s {in_s=1; next} /^\[/ {in_s=0}
    in_s { key=$1; gsub(/[ \t]/, "", key); if (key == k) { val=$2; sub(/#.*/, "", val); gsub(/^[ \t]+|[ \t]+$/, "", val); print val; exit } }
  ' config/config.ini
}

step "0. Vérification des services (démarrés par l'utilisateur)"
REQUIRED_SERVICES=(zookeeper kafka namenode datanode spark-master spark-worker mongodb postgres ollama mailpit api)
RUNNING="$("${DC[@]}" ps --services --filter "status=running" 2>/dev/null || true)"
MISSING=()
for svc in "${REQUIRED_SERVICES[@]}"; do
  grep -qx "$svc" <<<"$RUNNING" || MISSING+=("$svc")
done
if [ ${#MISSING[@]} -gt 0 ]; then
  fail "Services non démarrés : ${MISSING[*]}"
  fail "Démarrez d'abord le cluster vous-même :  docker compose up -d"
  fail "(premier lancement : construction des images, prévoir quelques minutes) puis relancez ./run.sh"
  exit 1
fi
ok "Conteneurs en cours d'exécution : ${REQUIRED_SERVICES[*]}"
spark_exec python3 /opt/project/scripts/wait_for_services.py

step "1. Réinitialisation des stockages (exécution reproductible)"
dc_exec namenode bash -c '
  hdfs dfsadmin -safemode wait >/dev/null 2>&1
  hdfs dfs -rm -r -f -skipTrash /datalake >/dev/null 2>&1 || true
  hdfs dfs -mkdir -p /datalake/raw /datalake/curated /datalake/quarantine /datalake/checkpoints /datalake/models
  hdfs dfs -chmod -R 777 /datalake'
ok "Data Lake HDFS initialisé (/datalake/{raw,curated,quarantine,checkpoints,models})"
spark_exec python3 /opt/project/scripts/reset_stores.py
spark_exec bash -c "mkdir -p /opt/project/output/logs && chmod -R 777 /opt/project/output"

step "2. Tests unitaires (pytest)"
if run_logged "$LOG_DIR/tests_unitaires.log" spark_exec bash -c \
     "set -o pipefail; cd /opt/project && python3 -m pytest -c tests/pytest.ini tests -q -p no:cacheprovider 2>&1 | sed 's/^/| INFO    | pytest | /'"; then
  ok "Tests unitaires réussis"
else
  warn "Des tests unitaires ont échoué (voir output/logs/tests_unitaires.log) - le pipeline continue"
fi

step "3. PARTIE 1 - Producteur Kafka -> Spark Structured Streaming -> HDFS (Parquet)"
info "Démarrage du job de streaming (4 requêtes : data lake, quarantaine, métriques/minute, métriques/type)"
run_logged "$LOG_DIR/partie1_streaming.log" spark_exec "${SPARK_SUBMIT[@]}" /opt/project/spark/streaming_job.py &
STREAM_PID=$!
for _ in $(seq 1 180); do
  [ -f "$OUTPUT_DIR/.streaming_ready" ] && break
  if ! kill -0 "$STREAM_PID" 2>/dev/null; then wait "$STREAM_PID"; fail "Le job de streaming s'est arrêté"; exit 1; fi
  sleep 2
done
[ -f "$OUTPUT_DIR/.streaming_ready" ] || { fail "Le job de streaming n'a pas démarré"; exit 1; }
ok "Streaming prêt - lancement du producteur Kafka"
run_logged "$LOG_DIR/producteur.log" spark_exec python3 /opt/project/producer/producer.py
info "Producteur terminé - attente de la consommation complète du topic par Spark..."
wait "$STREAM_PID"
STREAM_PID=""
ok "Streaming terminé"
dc_exec namenode bash -c 'echo "  Volume Parquet (raw) : $(hdfs dfs -du -s -h /datalake/raw/transactions | awk "{print \$1, \$2}")";
  echo "  Partitions :"; hdfs dfs -ls /datalake/raw/transactions | awk "/event_date/ {print \"    \" \$NF}"'

step "4. PARTIE 2 - HDFS -> Data Lab MongoDB (graphe) + PostgreSQL, export Gephi"
run_logged "$LOG_DIR/partie2_datalab.log" spark_exec "${SPARK_SUBMIT[@]}" /opt/project/spark/datalab_job.py
run_logged "$LOG_DIR/partie2_gephi.log" spark_exec python3 /opt/project/gephi/export_gephi.py
ok "Fichiers Gephi disponibles dans output/gephi/ (GEXF + CSV)"

step "5. PARTIE 3 - Modélisation IA (Spark MLlib : régression logistique vs random forest)"
run_logged "$LOG_DIR/partie3_ml.log" spark_exec "${SPARK_SUBMIT[@]}" /opt/project/spark/ml_job.py
ok "Métriques et graphiques dans output/ml/"

step "6. PARTIE 4 - Agent IA générative (explications conseiller + emails clients)"
PROVIDER="$(read_ini genai provider)"
MODEL="$(read_ini genai model)"
if [ "$PROVIDER" = "ollama" ]; then
  if dc_exec ollama ollama list 2>/dev/null | awk 'NR>1 {print $1}' | grep -qx "$MODEL"; then
    ok "Modèle $MODEL déjà présent dans Ollama"
  else
    info "Téléchargement du modèle $MODEL dans Ollama (une seule fois, ~1,3 Go)..."
    if dc_exec ollama ollama pull "$MODEL" >"$LOG_DIR/ollama_pull.log" 2>&1; then
      ok "Modèle $MODEL disponible"
    else
      warn "Téléchargement impossible (voir output/logs/ollama_pull.log) : l'agent utilisera ses gabarits de secours"
    fi
  fi
fi
run_logged "$LOG_DIR/partie4_genai.log" spark_exec python3 /opt/project/genai/fraud_agent.py
ok "Explications et emails dans output/genai/ - emails envoyés visibles sur http://localhost:8025 (Mailpit)"

step "7. Tests de charge, d'intégrité et de sécurité (PostgreSQL, MongoDB, API)"
run_logged "$LOG_DIR/tests_charge.log" spark_exec python3 /opt/project/scripts/load_test.py

step "8. Synthèse"
spark_exec python3 /opt/project/scripts/summary.py | tee "$LOG_DIR/synthese.log"
spark_exec chown -R "$(id -u):$(id -g)" /opt/project/output >/dev/null 2>&1 || true
rm -f "$OUTPUT_DIR/.streaming_ready" "$OUTPUT_DIR/.producer_done"

ELAPSED=$(( $(date +%s) - START_TS ))
echo
ok "${BOLD}Pipeline complet exécuté en $((ELAPSED / 60)) min $((ELAPSED % 60)) s${RESET}"
cat <<EOF

  Résultats ............ output/RESULTATS.md
  Gephi ................ output/gephi/*.gexf (Fichier > Ouvrir dans Gephi)
  HDFS ................. http://localhost:9870  (Utilities > Browse > /datalake)
  Spark ................ http://localhost:8080
  Data Lab MongoDB ..... http://localhost:8081  (Mongo Express)
  Emails d'alerte ...... http://localhost:8025  (Mailpit)
  API REST ............. http://localhost:8000/docs  (en-tête X-API-Key, voir config/secrets.env)
EOF
