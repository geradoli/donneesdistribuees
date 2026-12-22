#!/usr/bin/env bash
# Remet à zéro l'état du streaming : checkpoints, tables lake/stream, fichiers ready, topics Kafka.
set -euo pipefail
rm -rf ./checkpoints ./lake/stream ./resultats/ready_*
python 20_kafka_topics.py reset
echo "[reset] OK"
