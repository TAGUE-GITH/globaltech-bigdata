#!/usr/bin/env bash
# Lance le calcul du chiffre d'affaires par pays avec Hadoop Streaming (MapReduce sur YARN).
#
# Lancement, depuis le poste Windows :
#   docker exec namenode bash /opt/project/tools/mapreduce/lancer_mapreduce.sh
set -euo pipefail

ENTREE=${1:-/datalake/bench/commandes_csv}
SORTIE=/datalake/bench/ca_pays_mapreduce
DOSSIER=/opt/project/tools/mapreduce

hdfs dfs -rm -r -f -skipTrash "$SORTIE" >/dev/null 2>&1 || true
debut=$(date +%s)
yarn jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
  -D mapreduce.job.name="ca-pays-mapreduce" \
  -D mapreduce.job.reduces=1 \
  -files "$DOSSIER/mapper_ca.py,$DOSSIER/reducer_ca.py" \
  -mapper "python3 mapper_ca.py" \
  -reducer "python3 reducer_ca.py" \
  -input "$ENTREE" \
  -output "$SORTIE" 2>&1 | tee /tmp/mapreduce.log \
  | grep -E "Map input records|Reduce output records|structure_invalide|valeur_illisible|valeur_hors_regle|code_invalide|commande_annulee|ligne_valide|completed successfully|ERROR"
fin=$(date +%s)
echo "Durée totale : $((fin - debut)) s"
echo "Résultat :"
hdfs dfs -cat "$SORTIE/part-*" | sort -t$'\t' -k2 -nr