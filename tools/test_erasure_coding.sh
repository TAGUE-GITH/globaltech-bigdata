#!/usr/bin/env bash
# Compare la réplication 3 et l'erasure coding XOR-2-1 sur un même fichier :
#   1. espace physique occupé
#   2. lecture avec 0, 1 puis 2 DataNodes arrêtés (à faire depuis le PC, voir docs/erasure-coding.md)
#
# Étape 1, depuis le poste Windows :
#   docker exec namenode bash /opt/project/tools/test_erasure_coding.sh preparer
# Étape 2, après chaque arrêt de DataNode :
#   docker exec namenode bash /opt/project/tools/test_erasure_coding.sh lire
set -uo pipefail

DOSSIER=/tmp/test-ec
FICHIER=/tmp/gros.txt
POLITIQUE=XOR-2-1-1024k

preparer() {
  # Fichier de test : logs web + commandes de l'échantillon J1 (environ 18 Mo)
  cat /opt/project/data/echantillon/J1/logs_web/*.log \
      /opt/project/data/echantillon/J1/commandes/*.csv > "$FICHIER"
  echo "Taille du fichier de test : $(stat -c %s "$FICHIER") octets"

  hdfs ec -enablePolicy -policy "$POLITIQUE" >/dev/null 2>&1
  hdfs dfs -rm -r -f -skipTrash "$DOSSIER" >/dev/null 2>&1
  hdfs dfs -mkdir -p "$DOSSIER/replication" "$DOSSIER/xor"
  # Le dossier xor utilise l'erasure coding ; replication garde la réplication 3 par défaut
  hdfs ec -setPolicy -path "$DOSSIER/xor" -policy "$POLITIQUE" 2>&1 | grep -v Warning
  hdfs dfs -put -f "$FICHIER" "$DOSSIER/replication/"
  hdfs dfs -put -f "$FICHIER" "$DOSSIER/xor/" 2>/dev/null

  echo
  echo "Taille logique | espace physique | dossier"
  hdfs dfs -du "$DOSSIER"
}

lire() {
  # Relit chaque copie et compare son empreinte MD5 à celle du fichier d'origine
  local ref; ref=$(md5sum "$FICHIER" | cut -d' ' -f1)
  for d in replication xor; do
    rm -f "/tmp/lu_$d.txt"
    local t0 t1; t0=$(date +%s%N)
    hdfs dfs -get "$DOSSIER/$d/gros.txt" "/tmp/lu_$d.txt" >/dev/null 2>&1
    t1=$(date +%s%N)
    if [ -f "/tmp/lu_$d.txt" ] && [ "$(md5sum "/tmp/lu_$d.txt" | cut -d' ' -f1)" = "$ref" ]; then
      r="LECTURE OK, contenu identique"
    else
      r="ECHEC DE LECTURE"
    fi
    printf "  %-12s %-32s %6d ms\n" "$d" "$r" $(( (t1 - t0) / 1000000 ))
  done
}

case "${1:-}" in
  preparer) preparer ;;
  lire)     lire ;;
  *) echo "Usage : $0 preparer|lire" ; exit 1 ;;
esac
