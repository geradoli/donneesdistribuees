#!/usr/bin/env bash
# Usage : ./27_run_scenario.sh <label> [options du producteur]   ex. ./27_run_scenario.sh normal --rate 100
# Variables : DUR (durée de production, 60 s), MARGIN (temps de rattrapage après production, 60 s), TRIGGER (5 s)
set -euo pipefail
LABEL=$1; shift
DUR=${DUR:-60}; MARGIN=${MARGIN:-60}; TRIGGER=${TRIGGER:-5}
TAG="${LABEL}_$(date +%H%M%S)"
mkdir -p resultats
./26_reset.sh
python 22_stream_spark.py --tag "$TAG" --trigger "$TRIGGER" --stop-after $((DUR + MARGIN)) > "resultats/job_$TAG.log" 2>&1 &
JOB=$!
echo "[scenario] attente du démarrage du job (premier lancement : téléchargement des jars, plusieurs minutes)..."
until [ -f "resultats/ready_$TAG" ]; do
  kill -0 $JOB 2>/dev/null || { echo "Le job s'est arrêté : voir resultats/job_$TAG.log"; exit 1; }
  sleep 2
done
python 21_producteur.py --tag "$TAG" --duration "$DUR" "$@"
wait $JOB || true
python 24_analyse.py --tag "$TAG" --jobs "$TAG" --label "$LABEL"
