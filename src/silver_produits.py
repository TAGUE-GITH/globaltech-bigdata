"""Couche Silver des produits : historique des versions en SCD type 2.

Entrée  : /datalake/bronze/produits    (une ligne = une version d'un produit)
Sorties : /datalake/silver/produits    (une ligne = une version, avec sa période de validité)
          /datalake/rejects/produits   (versions écartées, avec leur motif)

SCD type 2 (Slowly Changing Dimension, type 2) : quand un produit change
(prix, famille), on ne remplace pas l'ancienne ligne, on en ajoute une nouvelle.
Chaque version a une date de début et une date de fin de validité. On peut
ainsi retrouver le prix catalogue en vigueur à n'importe quelle date.

J1 contient tout l'historique, J2 et J3 seulement les nouvelles versions (delta).
L'historique est donc recalculé à partir de TOUTES les livraisons Bronze reçues.

Lancement :
    docker exec spark-client spark-submit src/silver_produits.py J1
"""
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

from commun import charger_conf, creer_spark
from qualite import bilan, ecrire_rejets, separer, MOTIF

SOURCE = "produits"
COLONNES = ["product_id", "product_name", "family", "category",
            "unit_price_eur", "updated_at", "extracted_at"]


def lire_historique_bronze(spark, conf, date):
    """Toutes les versions reçues jusqu'à cette livraison (J1 complet + deltas)."""
    return (spark.read.parquet(f"{conf['datalake']}/bronze/{SOURCE}")
                 .where(F.col("date_ingestion") <= date))


def normaliser(df):
    for c in COLONNES:
        df = df.withColumn(c, F.when(F.trim(c) == "", None).otherwise(F.trim(c)))
    # Même famille écrite de plusieurs façons (AUTOMATISME, automatisme, Automatisme) :
    # première lettre en majuscule, le reste en minuscules -> Automatisme
    for c in ["family", "category"]:
        df = df.withColumn(c, F.concat(F.upper(F.substring(c, 1, 1)), F.lower(F.expr(f"substring({c}, 2)"))))
    return (df
            # Prix au format français "205,16" -> 205.16
            .withColumn("prix_lu", F.regexp_replace("unit_price_eur", ",", ".").cast("decimal(12,2)"))
            .withColumn("date_debut", F.to_date("updated_at", "yyyy-MM-dd"))
            .withColumn("extrait_le", F.to_timestamp("extracted_at", "yyyy-MM-dd'T'HH:mm:ss")))


def regles():
    return [
        ("structure_invalide",   F.col("_ligne_invalide").isNotNull()),
        ("identifiant_manquant", F.col("product_id").isNull()),
        ("prix_invalide",        F.col("prix_lu").isNull()),
        ("prix_negatif_ou_nul",  F.col("prix_lu") <= 0),
        ("date_debut_illisible", F.col("date_debut").isNull()),
    ]


def dedupliquer_versions(df):
    """Une seule version par (produit, date de début) : la plus récemment extraite."""
    fenetre = Window.partitionBy("product_id", "date_debut").orderBy(F.col("extrait_le").desc_nulls_last())
    numerote = df.withColumn("_rang", F.row_number().over(fenetre)).cache()
    avant = numerote.count()
    unique = numerote.where(F.col("_rang") == 1).drop("_rang")
    return unique, avant - unique.count()


def historiser(df):
    """Calcule la période de validité de chaque version (SCD type 2).

    date_fin = date de début de la version suivante du même produit (exclue).
    La dernière version n'a pas de date de fin : c'est la version courante.
    """
    par_produit = Window.partitionBy("product_id").orderBy("date_debut")
    return (df
            .withColumn("version", F.row_number().over(par_produit))
            .withColumn("date_fin", F.lead("date_debut").over(par_produit))
            .withColumn("est_courante", F.col("date_fin").isNull()))


def main():
    livraison = sys.argv[1] if len(sys.argv) > 1 else "J1"
    conf = charger_conf()
    date = conf["dates_livraison"][livraison]
    spark = creer_spark(conf, f"silver-produits-{livraison}")

    bronze = lire_historique_bronze(spark, conf, date)
    total = bronze.count()

    propres, rejets = separer(normaliser(bronze), regles())
    propres, nb_doublons = dedupliquer_versions(propres)
    dimension = historiser(propres).select(
        "product_id", "version", "product_name", "family", "category",
        F.col("prix_lu").alias("prix_catalogue_eur"),
        "date_debut", "date_fin", "est_courante",
        "extrait_le", "_livraison", "date_ingestion")

    # La dimension est recalculée en entier à chaque livraison : on remplace tout
    sortie = f"{conf['datalake']}/silver/{SOURCE}"
    dimension.write.mode("overwrite").parquet(sortie)
    ecrire_rejets(rejets, conf, SOURCE, COLONNES + ["_ligne_invalide"])

    silver = spark.read.parquet(sortie)
    rejets_ecrits = (spark.read.parquet(f"{conf['datalake']}/rejects/{SOURCE}")
                          .where(F.col("date_ingestion") <= date))
    ok = bilan(SOURCE, total, silver.count(), rejets_ecrits.count(), nb_doublons,
               rejets_ecrits.groupBy(MOTIF).count().orderBy(F.desc("count")).collect())
    stats = silver.groupBy("product_id").count().groupBy("count").agg(F.count("*").alias("n")).orderBy("count").collect()
    print("[silver]   produits par nombre de versions : "
          + ", ".join(f"{r['count']} version(s)={r['n']}" for r in stats))
    print(f"[silver]   versions courantes : {silver.where('est_courante').count()} "
          f"(une par produit : {silver.select('product_id').distinct().count()} produits)")
    spark.stop()
    if not ok:
        sys.exit("Silver produits : l'égalité propres + rejets + doublons = total n'est pas respectée.")


if __name__ == "__main__":
    main()