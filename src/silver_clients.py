"""Couche Silver des clients : doublons, valeurs manquantes, pseudonymisation.

Entrée  : /datalake/bronze/clients    (contient des données personnelles)
Sorties : /datalake/silver/clients    (une ligne par client, données personnelles pseudonymisées)
          /datalake/rejects/clients   (lignes écartées, avec leur motif)

J1 contient tous les clients, J2 et J3 seulement les nouveaux et les mises à jour
(delta). La table est donc recalculée à partir de TOUTES les livraisons Bronze reçues,
en gardant la version la plus récente de chaque client.

Lancement :
    docker exec spark-client spark-submit src/silver_clients.py J1
"""
import sys

from pyspark.errors import AnalysisException
from pyspark.sql import Window
from pyspark.sql import functions as F

from commun import charger_conf, creer_spark
from qualite import bilan, ecrire_rejets, pseudonymiser, separer, MOTIF

SOURCE = "clients"
COLONNES = ["customer_id", "company_name", "contact_first_name", "contact_last_name",
            "email", "phone", "country", "city", "segment", "created_at", "updated_at"]
# Données personnelles (RGPD) : remplacées par une empreinte en Silver
PERSONNELLES = ["contact_first_name", "contact_last_name", "email", "phone"]
# Noms de pays rencontrés dans les clients, ramenés au code ISO à 2 lettres
PAYS = {"FRANCE": "FR", "DEUTSCHLAND": "DE", "ESPAÑA": "ES", "ITALIA": "IT", "CHINA": "CN",
        "NEDERLAND": "NL", "UNITED KINGDOM": "GB", "BELGIQUE": "BE", "POLSKA": "PL", "USA": "US"}


def normaliser(df):
    for c in COLONNES:
        df = df.withColumn(c, F.when(F.trim(c) == "", None).otherwise(F.trim(c)))
    pays_maj = F.upper("country")
    table_pays = F.create_map(*[F.lit(x) for kv in PAYS.items() for x in kv])
    return (df
            .withColumn("country", F.coalesce(table_pays[pays_maj], pays_maj, F.lit("INCONNU")))
            .withColumn("segment", F.coalesce("segment", F.lit("Inconnu")))
            # Deux formats de date de création : 2021-02-27 et 27/02/2021
            .withColumn("date_creation", F.coalesce(F.to_date("created_at", "yyyy-MM-dd"),
                                                    F.to_date("created_at", "dd/MM/yyyy")))
            .withColumn("mis_a_jour_le", F.to_timestamp("updated_at", "yyyy-MM-dd'T'HH:mm:ss"))
            .withColumn("email_valide", F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")))


def regles():
    # Un client sans identifiant est inutilisable. Les autres valeurs manquantes
    # (e-mail, pays, segment) ne justifient pas un rejet : on perdrait les
    # commandes de ces clients dans les analyses.
    return [
        ("structure_invalide",   F.col("_ligne_invalide").isNotNull()),
        ("identifiant_manquant", F.col("customer_id").isNull()),
    ]


def dedupliquer_clients(df):
    """Une seule ligne par client : la plus récente, puis la plus complète."""
    remplies = sum(F.col(c).isNotNull().cast("int") for c in COLONNES)
    fenetre = Window.partitionBy("customer_id").orderBy(
        F.col("mis_a_jour_le").desc_nulls_last(), F.col("date_ingestion").desc(), remplies.desc())
    numerote = df.withColumn("_rang", F.row_number().over(fenetre)).cache()
    avant = numerote.count()
    unique = numerote.where(F.col("_rang") == 1).drop("_rang")
    return unique, avant - unique.count()


def main():
    livraison = sys.argv[1] if len(sys.argv) > 1 else "J1"
    conf = charger_conf()
    date = conf["dates_livraison"][livraison]
    spark = creer_spark(conf, f"silver-clients-{livraison}")

    bronze = (spark.read.parquet(f"{conf['datalake']}/bronze/{SOURCE}")
                   .where(F.col("date_ingestion") <= date))
    total = bronze.count()

    propres, rejets = separer(normaliser(bronze), regles())
    propres, nb_doublons = dedupliquer_clients(propres)

    sel = conf["sel_pseudonymisation"]
    for c in PERSONNELLES:
        propres = propres.withColumn(f"{c}_pseudo", pseudonymiser(c, sel))
    dimension = propres.select(
        "customer_id", "company_name",
        *[f"{c}_pseudo" for c in PERSONNELLES],
        "email_valide", "country", "city", "segment",
        "date_creation", "mis_a_jour_le", "_livraison", "date_ingestion")

    sortie = f"{conf['datalake']}/silver/{SOURCE}"
    dimension.write.mode("overwrite").parquet(sortie)
    ecrire_rejets(rejets, conf, SOURCE, COLONNES + ["_ligne_invalide"])

    silver = spark.read.parquet(sortie)
    # S'il n'y a aucun rejet, Spark n'écrit aucun fichier : le dossier est illisible
    try:
        rejets_ecrits = (spark.read.parquet(f"{conf['datalake']}/rejects/{SOURCE}")
                              .where(F.col("date_ingestion") <= date))
        nb_rejets = rejets_ecrits.count()
        motifs = rejets_ecrits.groupBy(MOTIF).count().orderBy(F.desc("count")).collect()
    except AnalysisException:
        nb_rejets, motifs = 0, []
    ok = bilan(SOURCE, total, silver.count(), nb_rejets, nb_doublons, motifs)
    st = silver.select(
        F.sum((F.col("country") == "INCONNU").cast("int")).alias("pays"),
        F.sum((F.col("segment") == "Inconnu").cast("int")).alias("seg"),
        F.sum((~F.col("email_valide")).cast("int")).alias("mail")).first()
    print(f"[silver]   gardés avec valeur inconnue : pays={st['pays']}, segment={st['seg']} ; "
          f"e-mail invalide signalé={st['mail']}")
    print(f"[silver]   identifiants uniques : {silver.count() == silver.select('customer_id').distinct().count()}")
    spark.stop()
    if not ok:
        sys.exit("Silver clients : l'égalité propres + rejets + doublons = total n'est pas respectée.")


if __name__ == "__main__":
    main()
