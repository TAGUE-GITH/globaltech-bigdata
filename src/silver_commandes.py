"""Couche Silver des commandes : typage, corrections, contrôles, rejets, doublons.

Entrée  : /datalake/bronze/commandes   (toutes les colonnes en texte)
Sorties : /datalake/silver/commandes   (colonnes typées, une ligne par commande)
          /datalake/rejects/commandes  (lignes écartées, avec leur motif)

Les règles appliquent les constats de docs/anomalies-j1.md et les décisions de l'équipe.

Lancement :
    docker exec spark-client spark-submit src/silver_commandes.py J1
"""
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

from commun import charger_conf, creer_spark
from qualite import (bilan, ecrire_partition, ecrire_rejets, lire_bronze, separer, MOTIF)

SOURCE = "commandes"
COLONNES = ["order_id", "order_ts", "customer_id", "product_id", "quantity",
            "unit_price_eur", "country", "warehouse_id", "channel", "status"]
CANAUX = ["web", "edi", "commercial", "partenaire"]

# Décision 3 : en cas de statuts différents pour une même commande,
# on garde le plus avancé. L'annulation passe en dernier, par prudence.
RANG_STATUT = {"SHIPPED": 1, "COMPLETED": 2, "RETURNED": 3, "CANCELLED": 4}

# Noms de pays rencontrés, ramenés au code ISO 3166-1 alpha-2
PAYS = {"FRA": "FR", "FRANCE": "FR", "DEU": "DE", "DEUTSCHLAND": "DE", "GERMANY": "DE",
        "ESP": "ES", "ESPAÑA": "ES", "ESPANA": "ES", "SPAIN": "ES", "ITA": "IT", "ITALIA": "IT",
        "ITALY": "IT", "USA": "US", "UNITED STATES": "US", "GBR": "GB", "UNITED KINGDOM": "GB",
        "UK": "GB", "CHN": "CN", "CHINA": "CN", "BEL": "BE", "BELGIQUE": "BE", "BELGIUM": "BE",
        "NLD": "NL", "NEDERLAND": "NL", "NETHERLANDS": "NL", "POL": "PL", "POLSKA": "PL", "POLAND": "PL"}


def recuperer_point_virgule(df):
    """Relit les lignes écrites avec « ; » comme séparateur au lieu de « , ».

    En Bronze, ces lignes sont entières dans _ligne_invalide. Si on obtient
    exactement 10 champs en coupant aux « ; », la ligne est récupérée.
    """
    morceaux = F.split("_ligne_invalide", ";")
    recuperable = F.col("_ligne_invalide").isNotNull() & (F.size(morceaux) == len(COLONNES))
    for i, c in enumerate(COLONNES):
        df = df.withColumn(c, F.when(recuperable, morceaux.getItem(i)).otherwise(F.col(c)))   
    return (df.withColumn("separateur_corrige", recuperable)
              .withColumn("_ligne_invalide",
                          F.when(recuperable, None).otherwise(F.col("_ligne_invalide"))))


def normaliser(df, date_livraison):
    """Nettoie et type les colonnes. Les valeurs impossibles à lire deviennent null."""
    # Espaces superflus (« FR » entouré d'espaces), valeurs vides -> null
    for c in COLONNES:
        df = df.withColumn(c, F.when(F.trim(c) == "", None).otherwise(F.trim(c)))

    # Dates : quatre formats rencontrés, tous à l'heure de Paris
    ts = F.coalesce(
        F.to_timestamp("order_ts", "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp("order_ts", "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp("order_ts", "dd/MM/yyyy HH:mm:ss"),
        F.when(F.col("order_ts").rlike(r"^\d{13}$"),             # millisecondes depuis 1970
               F.timestamp_millis(F.col("order_ts").cast("long"))))

    # Pays : majuscules, puis table de correspondance des noms et codes à 3 lettres
    pays_maj = F.upper("country")
    table_pays = F.create_map(*[F.lit(x) for kv in PAYS.items() for x in kv])
    pays = F.coalesce(table_pays[pays_maj], pays_maj)
    # Décision 2 : pays manquant -> pays de l'entrepôt (WH-FR-01 -> FR), vérifié à 100 % sur J1
    pays_entrepot = F.regexp_extract("warehouse_id", r"^WH-([A-Z]{2})-", 1)
    pays_deduit = F.col("country").isNull() & (pays_entrepot != "")

    return (df
            .withColumn("order_ts_lu", ts)
            .withColumn("quantity_lue", F.col("quantity").cast("int"))
            .withColumn("prix_lu", F.col("unit_price_eur").cast("decimal(12,2)"))
            .withColumn("pays_deduit", pays_deduit)
            .withColumn("country", F.when(pays_deduit, pays_entrepot).otherwise(pays))
            .withColumn("status", F.upper("status"))
            .withColumn("date_livraison", F.to_date(F.lit(date_livraison))))


def marquer_references(df, spark, conf, date_livraison):
    """Ajoute deux colonnes : le client et le produit existent-ils dans leurs fichiers ?

    On prend toutes les livraisons Bronze jusqu'à celle-ci : en J2, une commande
    peut concerner un client livré en J1.
    """
    def connus(source, cle):
        return (spark.read.parquet(f"{conf['datalake']}/bronze/{source}")
                     .where(F.col("date_ingestion") <= date_livraison)
                     .select(F.trim(cle).alias(cle)).distinct()
                     .withColumn(f"{source}_connu", F.lit(True)))
    # Les tables de référence sont petites : Spark les copie sur chaque exécuteur
    # (broadcast) au lieu de redistribuer les 100 000 commandes.
    return (df.join(F.broadcast(connus("clients", "customer_id")), "customer_id", "left")
              .join(F.broadcast(connus("produits", "product_id")), "product_id", "left"))


def regles():
    """Règles qualité, dans l'ordre où elles sont testées."""
    q, p, ts = F.col("quantity_lue"), F.col("prix_lu"), F.col("order_ts_lu")
    return [
        ("structure_invalide",   F.col("_ligne_invalide").isNotNull()),
        ("identifiant_manquant", F.col("order_id").isNull()),
        ("date_manquante",       F.col("order_ts").isNull()),
        ("date_illisible",       ts.isNull()),
        # Décision 1 : décembre 2025 est gardé ; seules les dates postérieures
        # à la livraison sont impossibles
        ("date_future",          F.to_date(ts) > F.col("date_livraison")),
        ("client_manquant",      F.col("customer_id").isNull()),
        ("produit_manquant",     F.col("product_id").isNull()),
        ("quantite_manquante",   F.col("quantity").isNull()),
        ("quantite_invalide",    q.isNull()),
        ("quantite_nulle",       q == 0),
        ("quantite_negative",    q < 0),
        ("prix_manquant",        F.col("unit_price_eur").isNull()),
        ("prix_invalide",        p.isNull()),
        ("prix_negatif_ou_nul",  p <= 0),
        ("pays_invalide",        ~F.coalesce(F.col("country"), F.lit("")).rlike("^[A-Z]{2}$")),
        ("statut_invalide",      ~F.col("status").isin(list(RANG_STATUT))),
        ("canal_invalide",       ~F.col("channel").isin(CANAUX)),
        ("client_inconnu",       F.col("clients_connu").isNull()),
        ("produit_inconnu",      F.col("produits_connu").isNull()),
    ]


def dedupliquer_commandes(df):
    """Une seule ligne par order_id : celle dont le statut est le plus avancé.

    Couvre les doublons exacts (même statut) et les mises à jour de statut.
    Retourne (df, nb_doublons).
    """
    rang = F.create_map(*[F.lit(x) for kv in RANG_STATUT.items() for x in kv])[F.col("status")]
    fenetre = Window.partitionBy("order_id").orderBy(rang.desc(), F.col("_fichier_source"))
    numerote = df.withColumn("_rang", F.row_number().over(fenetre)).cache()
    avant = numerote.count()
    unique = numerote.where(F.col("_rang") == 1).drop("_rang")
    return unique, avant - unique.count()


def main():
    livraison = sys.argv[1] if len(sys.argv) > 1 else "J1"
    conf = charger_conf()
    date = conf["dates_livraison"][livraison]
    spark = creer_spark(conf, f"silver-commandes-{livraison}")

    bronze = lire_bronze(spark, conf, SOURCE, livraison)
    total = bronze.count()

    prepare = marquer_references(
        normaliser(recuperer_point_virgule(bronze), date), spark, conf, date)
    propres, rejets = separer(prepare, regles())
    propres, nb_doublons = dedupliquer_commandes(propres)

    propres = propres.select(
        "order_id",
        F.col("order_ts_lu").alias("order_ts"),
        F.to_date("order_ts_lu").alias("date_commande"),
        "customer_id", "product_id",
        F.col("quantity_lue").alias("quantity"),
        F.col("prix_lu").alias("unit_price_eur"),
        "country", "pays_deduit", "warehouse_id", "channel", "status",
        "separateur_corrige", "_livraison", "_fichier_source", "date_ingestion")

    ecrire_partition(propres, f"{conf['datalake']}/silver/{SOURCE}")
    ecrire_rejets(rejets, conf, SOURCE, COLONNES + ["_ligne_invalide"])

    # Bilan, relu depuis HDFS
    ecrit = lambda couche: (spark.read.parquet(f"{conf['datalake']}/{couche}/{SOURCE}")
                                 .where(F.col("date_ingestion") == date))
    silver = ecrit("silver")
    rejets_ecrits = ecrit("rejects")
    ok = bilan(SOURCE, total, silver.count(), rejets_ecrits.count(), nb_doublons,
               rejets_ecrits.groupBy(MOTIF).count().orderBy(F.desc("count")).collect())
    corrections = silver.select(
        F.sum(F.col("pays_deduit").cast("int")).alias("pays"),
        F.sum(F.col("separateur_corrige").cast("int")).alias("sep")).first()
    print(f"[silver]   corrigées : pays déduit de l'entrepôt={corrections['pays']}, "
          f"séparateur « ; »={corrections['sep']}")
    spark.stop()
    if not ok:
        sys.exit("Silver commandes : l'égalité propres + rejets + doublons = total n'est pas respectée.")


if __name__ == "__main__":
    main()
