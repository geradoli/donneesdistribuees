#!/usr/bin/env bash
# Bout en bout : génération (kit) -> 2 lots (octobre, novembre) Bronze/Silver/Gold -> démo de versioning.
set -euo pipefail
ECH="${ECHELLE:-0.05}"
rm -rf ./lake ./donnees_brutes
python generer_donnees_projet.py --echelle "$ECH" --graine 42 --sortie donnees_brutes

python 01_bronze.py --batch-id 1 --date-to 2026-11-01
python 02_silver.py --batch-id 1
python 03_gold.py

python 01_bronze.py --batch-id 2 --date-from 2026-11-01 --no-reference
python 02_silver.py --batch-id 2
python 03_gold.py

python 04_demo_versioning.py | tee demo_versioning.log
