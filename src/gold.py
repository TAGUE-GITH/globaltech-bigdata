"""Couche Gold : modèle en étoile et indicateurs métier.

Entrée  : /datalake/silver/{commandes, produits, clients, logs_web}
Sorties : /datalake/gold/<table>   (lisible par les analystes, droits 755)

Modèle en étoile :
                       dim_date
                          |
    dim_client --- fait_commandes --- dim_produit (SCD type 2)
                          |
                       dim_pays

Indicateurs :
    1. ind_ca_pays_mois         chiffre d'affaires par pays et par mois
    2. ind_top_produits_pays    top 5 des produits par pays      (fonction de fenêtre rank)
    3. ind_ca_moyenne_mobile    CA quotidien et moyenne mobile 7 jours (fenêtre glissante)
    4. ind_remise_famille       prix facturé contre prix catalogue en vigueur à la date de commande (SCD 2)
    5. ind_taux_annulation      taux d'annulation et de retour par canal
    6. ind_panier_segment       panier moyen par segment de client
    7. ind_erreurs_web          taux d'erreurs 404 et 5xx par jour (logs web)
    8. ind_incidents_web        détection d'incident : heures anormales en erreurs 5xx

Lancement :
    docker exec spark-client spark-submit src/gold.py
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from commun import charger_conf, creer_spark


def construire_fait_commandes(commandes, produits):
    """Table de faits : une ligne par commande, avec le prix catalogue applicable.

    Jointure SCD type 2 : on rattache chaque commande à la version du produit
    en vigueur à sa date : date_debut <= date_commande < date_fin (ou date_fin vide).
    """
    p = produits.select("product_id", "version", "family", "prix_catalogue_eur", "date_debut", "date_fin")
    c = commandes.alias("c")
    jointure = (F.col("c.product_id") == p.product_id) \
        & (F.col("c.date_commande") >= p.date_debut) \
        & (p.date_fin.isNull() | (F.col("c.date_commande") < p.date_fin))
    fait = c.join(F.broadcast(p), jointure, "left").select(
        "c.order_id", "c.date_commande", "c.order_ts", "c.customer_id", "c.product_id",
        F.col("version").alias("version_produit"), "family",
        "c.quantity", "c.unit_price_eur", "prix_catalogue_eur",
        "c.country", "c.channel", "c.status", "c.warehouse_id")
    # Règle métier : CA = quantité × prix unitaire facturé, hors commandes annulées
    montant = (F.col("quantity") * F.col("unit_price_eur")).cast("decimal(14,2)")
    return (fait
            .withColumn("montant_eur", montant)
            .withColumn("ca_eur", F.when(F.col("status") == "CANCELLED", F.lit(0)).otherwise(montant)
                        .cast("decimal(14,2)")))


def construire_dim_date(fait):
    bornes = fait.select(F.min("date_commande").alias("debut"), F.max("date_commande").alias("fin"))
    return (bornes.select(F.explode(F.sequence("debut", "fin")).alias("date"))
                  .select("date",
                          F.year("date").alias("annee"), F.month("date").alias("mois"),
                          F.date_format("date", "yyyy-MM").alias("annee_mois"),
                          F.dayofweek("date").alias("jour_semaine"),
                          F.weekofyear("date").alias("semaine"),
                          F.dayofweek("date").isin(1, 7).alias("est_weekend")))


def main():
    conf = charger_conf()
    base = conf["datalake"]
    spark = creer_spark(conf, "gold")
    lire = lambda t: spark.read.parquet(f"{base}/silver/{t}")
    ecrire = lambda df, t: df.write.mode("overwrite").parquet(f"{base}/gold/{t}")

    commandes, produits, clients, logs = (lire(t) for t in ["commandes", "produits", "clients", "logs_web"])

    # ---------- Modèle en étoile ----------
    fait = construire_fait_commandes(commandes, produits).cache()
    ecrire(fait, "fait_commandes")
    ecrire(produits, "dim_produit")
    ecrire(clients.select("customer_id", "company_name", "country", "city", "segment", "date_creation"),
           "dim_client")
    ecrire(construire_dim_date(fait), "dim_date")
    ecrire(fait.select("country").distinct()
               .join(fait.groupBy("country").agg(F.collect_set("warehouse_id").alias("entrepots")), "country"),
           "dim_pays")

    valides = fait.where(F.col("status") != "CANCELLED")

    # ---------- 1. CA par pays et par mois ----------
    ecrire(valides.groupBy("country", F.date_format("date_commande", "yyyy-MM").alias("annee_mois"))
                  .agg(F.sum("ca_eur").alias("ca_eur"), F.countDistinct("order_id").alias("nb_commandes")),
           "ind_ca_pays_mois")

    # ---------- 2. Top 5 des produits par pays (fonction de fenêtre) ----------
    par_pays = Window.partitionBy("country").orderBy(F.desc("ca_eur"))
    top = (valides.groupBy("country", "product_id").agg(F.sum("ca_eur").alias("ca_eur"))
                  .withColumn("rang", F.rank().over(par_pays))
                  .where(F.col("rang") <= 5))
    ecrire(top, "ind_top_produits_pays")

    # ---------- 3. CA quotidien et moyenne mobile sur 7 jours ----------
    jours = Window.orderBy("date_commande").rowsBetween(-6, 0)
    ecrire(valides.groupBy("date_commande").agg(F.sum("ca_eur").alias("ca_jour_eur"))
                  .withColumn("ca_moyenne_mobile_7j", F.avg("ca_jour_eur").over(jours).cast("decimal(14,2)")),
           "ind_ca_moyenne_mobile")

    # ---------- 4. Remise : prix facturé contre prix catalogue à la date de commande ----------
    remise = valides.where(F.col("prix_catalogue_eur").isNotNull()).withColumn(
        "taux_remise", 1 - F.col("unit_price_eur") / F.col("prix_catalogue_eur"))
    ecrire(remise.groupBy("family").agg(
               F.count("*").alias("nb_lignes"),
               F.round(F.avg("taux_remise") * 100, 2).alias("remise_moyenne_pct"),
               F.sum((F.col("version_produit") > 1).cast("int")).alias("lignes_prix_mis_a_jour")),
           "ind_remise_famille")

    # ---------- 5. Taux d'annulation et de retour par canal ----------
    ecrire(fait.groupBy("channel").agg(
               F.count("*").alias("nb_commandes"),
               F.round(F.avg((F.col("status") == "CANCELLED").cast("int")) * 100, 2).alias("taux_annulation_pct"),
               F.round(F.avg((F.col("status") == "RETURNED").cast("int")) * 100, 2).alias("taux_retour_pct")),
           "ind_taux_annulation")

    # ---------- 6. Panier moyen par segment de client ----------
    ecrire(valides.join(clients.select("customer_id", "segment"), "customer_id", "left")
                  .groupBy("segment").agg(
                      F.countDistinct("customer_id").alias("nb_clients"),
                      F.round(F.avg("ca_eur"), 2).alias("panier_moyen_eur"),
                      F.sum("ca_eur").alias("ca_eur")),
           "ind_panier_segment")

    # ---------- 7. Taux d'erreurs web par jour et détection d'incident ----------
    erreurs = logs.groupBy("jour").agg(
        F.count("*").alias("nb_requetes"),
        F.sum((F.col("statut") == 404).cast("int")).alias("nb_404"),
        F.sum((F.col("statut") >= 500).cast("int")).alias("nb_5xx")) \
        .withColumn("taux_404_pct", F.round(F.col("nb_404") / F.col("nb_requetes") * 100, 2)) \
        .withColumn("taux_5xx_pct", F.round(F.col("nb_5xx") / F.col("nb_requetes") * 100, 2))
    ecrire(erreurs, "ind_erreurs_web")

    # Détection d'incident, heure par heure : un incident dure souvent moins d'une
    # journée et disparaît dans la moyenne quotidienne. Une heure est en incident si
    # son taux d'erreurs 5xx dépasse le taux horaire moyen + 4 écarts-types.
    # (4 et non 3 : avec environ 70 requêtes par heure, 3 écarts-types signalent
    #  déjà des heures à 4 erreurs, qui relèvent du hasard.)
    par_heure = logs.groupBy(F.date_trunc("hour", "horodatage").alias("heure")).agg(
        F.count("*").alias("nb_requetes"),
        F.sum((F.col("statut") >= 500).cast("int")).alias("nb_5xx")) \
        .withColumn("taux_5xx_pct", F.round(F.col("nb_5xx") / F.col("nb_requetes") * 100, 2))
    stats = par_heure.select(F.avg("taux_5xx_pct").alias("m"), F.stddev("taux_5xx_pct").alias("s")).first()
    seuil = stats["m"] + 4 * stats["s"]
    ecrire(par_heure.withColumn("seuil_pct", F.lit(round(seuil, 2)))
                    .withColumn("incident", F.col("taux_5xx_pct") > seuil),
           "ind_incidents_web")

    # ---------- Résumé ----------
    print("\n[gold] tables écrites dans", f"{base}/gold")
    ca_total = valides.agg(F.sum("ca_eur")).first()[0]
    sans_prix = fait.where(F.col("prix_catalogue_eur").isNull()).count()
    print(f"[gold] fait_commandes : {fait.count()} lignes, CA total hors annulations = {ca_total} EUR")
    print(f"[gold] commandes sans version de produit à leur date : {sans_prix}")
    for r in spark.read.parquet(f"{base}/gold/ind_incidents_web").where("incident").orderBy("heure").collect():
        print(f"[gold] incident web : {r['heure']}, {r['nb_5xx']} erreurs 5xx sur {r['nb_requetes']} requêtes "
              f"= {r['taux_5xx_pct']} % (seuil {r['seuil_pct']} %)")
    for r in spark.read.parquet(f"{base}/gold/ind_top_produits_pays").where("country = 'FR'").orderBy("rang").collect():
        print(f"[gold] top FR n°{r['rang']} : {r['product_id']} ({r['ca_eur']} EUR)")
    spark.stop()


if __name__ == "__main__":
    main()