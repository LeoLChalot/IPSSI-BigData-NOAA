#!/usr/bin/env bash
# =============================================================================
# init.sh — script de récupération des données, exécuté par le conteneur
# Docker `init` (voir docker-compose.yml).
#
#  1. Télécharge dans le volume `raw-data` :
#       - les métadonnées NOAA GHCN-Daily (stations, inventaire, pays, readme)
#       - les fichiers bruts `.dly` (format fixe) d'une sélection de 1069
#         stations couvrant 1814 -> aujourd'hui (> 4 Go au total)
#  2. Copie l'intégralité des fichiers BRUTS dans HDFS (/raw/...) via WebHDFS
#  3. Pose le flag /raw/_READY qui déclenche le job Spark batch
# =============================================================================
set -euo pipefail

echo "=============================================================="
echo " init.sh — ingestion NOAA GHCN-Daily dans HDFS"
echo "=============================================================="

python3 /app/fetch_load.py

echo "init.sh terminé avec succès."
