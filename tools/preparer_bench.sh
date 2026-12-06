#!/usr/bin/env bash
# Prépare un jeu de commandes agrandi pour les mesures de performance (Lots 6 et 7).
#
# L'échantillon J1 (100 000 commandes, 8 Mo) est trop petit pour mesurer quoi que ce
# soit : les temps seraient dominés par le démarrage des traitements. On le recopie
# 20 fois, ce qui donne environ 2 millions de lignes (170 Mo), un volume proche
# d'une demi-livraison réelle (4 millions de commandes).
#
# Lancement, depuis le poste Windows :
#   docker exec namenode bash /opt/project/tools/preparer_bench.sh
set -euo pipefail

FACTEUR=${1:-20}
SOURCE=/datalake/landing/commandes/livraison=J1
CIBLE=/datalake/bench/commandes_csv

hdfs dfs -rm -r -f -skipTrash "$CIBLE" >/dev/null 2>&1 || true
hdfs dfs -mkdir -p "$CIBLE"
# Les originaux et les copies sont dans deux dossiers séparés : on ne recopie
# que les originaux.
originaux=$(mktemp -d)
copies=$(mktemp -d)
trap 'rm -rf "$originaux" "$copies"' EXIT
hdfs dfs -get "$SOURCE"/*.csv "$originaux/"
for i in $(seq -w 1 "$FACTEUR"); do
  for f in "$originaux"/*.csv; do
    cp "$f" "$copies/copie_${i}_$(basename "$f")"
  done
done
hdfs dfs -put "$copies"/*.csv "$CIBLE/"

echo "Jeu de test : $(hdfs dfs -ls "$CIBLE" | grep -c csv) fichiers"
hdfs dfs -du -s -h "$CIBLE"