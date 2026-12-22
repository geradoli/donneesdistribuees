#!/usr/bin/env bash
# Panne brutale (SIGKILL) du job Spark pendant la production, redémarrage sur les MÊMES checkpoints, puis bilan.
# Variables : DUR (90 s), CRASH (40 s après le démarrage effectif), RATE (200)
set -euo pipefail
DUR=${DUR:-90}; CRASH=${CRASH:-40}; RATE=${RATE:-200}
TAG="resil_$(date +%H%M%S)"
mkdir -p resultats
./26_reset.sh
python 22_stream_spark.py --tag "${TAG}_a" --crash-after "$CRASH" > "resultats/job_${TAG}_a.log" 2>&1 &
JOB_A=$!
until [ -f "resultats/ready_${TAG}_a" ]; do sleep 2; done
python 21_producteur.py --tag "$TAG" --duration "$DUR" --rate "$RATE" --dup-frac 0.02 &
PROD=$!
wait $JOB_A || echo "[resilience] job A interrompu (code $?) comme prévu"
date +%s > "resultats/${TAG}_crash_time"
sleep 5                                                    # la production continue pendant la panne
python 22_stream_spark.py --tag "${TAG}_b" --stop-after $((DUR + 90)) > "resultats/job_${TAG}_b.log" 2>&1 &
JOB_B=$!
wait $PROD
wait $JOB_B || true
python 24_analyse.py --tag "$TAG" --jobs "${TAG}_a" "${TAG}_b" --recovery-tag "${TAG}_b" --label "resilience"
