"""Chiffre d'affaires par pays avec Spark, mêmes règles que la version MapReduce.

Sert à comparer Spark et MapReduce sur un calcul identique (Lot 6) :
mêmes fichiers d'entrée, mêmes règles de validation, mêmes compteurs.

Lancement :
    docker exec spark-client spark-submit src/ca_pays_spark.py
"""
import sys
import time

from pyspark.sql import functions as F

from commun import charger_conf, creer_spark

STATUTS = ["COMPLETED", "SHIPPED", "CANCELLED", "RETURNED"]


def main():
    entree = sys.argv[1] if len(sys.argv) > 1 else "/datalake/bench/commandes_csv"
    conf = charger_conf()
    spark = creer_spark(conf, "ca-pays-spark")
    spark.sparkContext.setLogLevel("WARN")
    debut = time.time()

    lignes = spark.read.text(f"hdfs://namenode:8020{entree}")
    champs = F.split("value", ",")
    quantite = champs.getItem(4).cast("int")
    prix = champs.getItem(5).cast("double")
    pays = F.upper(F.trim(champs.getItem(6)))
    statut = F.upper(F.trim(champs.getItem(9)))

    # Une seule colonne « categorie » : le compteur dans lequel tombe chaque ligne
    categorie = (F.when(F.size(champs) != 10, "structure_invalide")
                  .when(quantite.isNull() | prix.isNull(), "valeur_illisible")
                  .when((quantite <= 0) | (prix <= 0), "valeur_hors_regle")
                  .when(~pays.rlike("^[A-Z]{2}$") | ~statut.isin(STATUTS), "code_invalide")
                  .when(statut == "CANCELLED", "commande_annulee")
                  .otherwise("ligne_valide"))
    donnees = (lignes.where(~F.col("value").startswith("order_id,"))
                     .select(categorie.alias("categorie"), pays.alias("pays"),
                             (quantite * prix).alias("montant"))
                     .cache())

    compteurs = donnees.groupBy("categorie").count().collect()
    ca = (donnees.where(F.col("categorie") == "ligne_valide")
                 .groupBy("pays").agg(F.round(F.sum("montant"), 2).alias("ca_eur"))
                 .orderBy(F.desc("ca_eur")).collect())
    duree = time.time() - debut

    print(f"\n[spark] lignes lues : {lignes.count()} (en-têtes compris)")
    for r in sorted(compteurs, key=lambda r: r["categorie"]):
        print(f"[spark] {r['categorie']:<20} {r['count']:>9}")
    for r in ca:
        print(f"[spark] {r['pays']}\t{r['ca_eur']:.2f}")
    print(f"[spark] durée du calcul : {duree:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()