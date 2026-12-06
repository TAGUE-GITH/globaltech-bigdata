"""Benchmark (Lot 7) : version naïve contre versions optimisées d'un même indicateur.

Indicateur mesuré : chiffre d'affaires par pays et par famille de produits
= commandes (2 millions de lignes) jointes au catalogue des produits.
Le produit P00042 représente 25 % des commandes : la jointure est déséquilibrée (skew).

Leviers testés :
    1. format          CSV avec inférence du schéma  ->  Parquet
    2. compression     aucune / snappy / gzip
    3. partitions      200 (défaut) / 64 / 16 / 8 / 4 partitions de shuffle
    4. skew, méthode A salage de la clé de jointure
    5. skew, méthode B AQE (Adaptive Query Execution) avec découpage des partitions déséquilibrées
    6. jointure        broadcast du petit catalogue
    7. cache           deux indicateurs calculés sur la même jointure

Chaque variante est exécutée 3 fois ; on garde la meilleure durée (la première
exécution paie des coûts de démarrage qui ne dépendent pas de la variante).

Pré-requis : docker exec namenode bash /opt/project/tools/preparer_bench.sh
Lancement  : docker exec spark-client spark-submit src/benchmark.py
"""
import statistics
import time

from pyspark.sql import functions as F

from commun import charger_conf, creer_spark

BENCH = "hdfs://namenode:8020/datalake/bench"
REPETITIONS = 3
resultats = []


def mesurer(nom, action, repetitions=REPETITIONS):
    """Exécute action() plusieurs fois et garde la meilleure durée."""
    durees = []
    for _ in range(repetitions):
        debut = time.time()
        action()
        durees.append(time.time() - debut)
    meilleure = min(durees)
    resultats.append((nom, meilleure))
    print(f"[bench] {nom:<55} {meilleure:6.1f} s   (essais : {', '.join(f'{d:.1f}' for d in durees)})")
    return meilleure


def regler(spark, aqe, broadcast, partitions):
    spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", str(aqe).lower())
    # -1 interdit la jointure broadcast : Spark doit redistribuer les deux côtés
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB" if broadcast else "-1")
    spark.conf.set("spark.sql.shuffle.partitions", str(partitions))


def commandes_valides(df):
    return (df.where((F.col("quantity").cast("int") > 0) & (F.col("unit_price_eur").cast("double") > 0)
                     & (F.upper(F.trim("status")) != "CANCELLED"))
              .select("product_id", F.upper(F.trim("country")).alias("country"),
                      (F.col("quantity").cast("int") * F.col("unit_price_eur").cast("double")).alias("montant")))


def indicateur(commandes, produits):
    return (commandes.join(produits, "product_id")
                     .groupBy("country", "family").agg(F.sum("montant").alias("ca_eur")))


def executer(df):
    # Le format « noop » exécute tout le calcul sans rien écrire : on mesure le calcul seul
    df.write.format("noop").mode("overwrite").save()


def tailles_partitions(df, colonnes, n):
    """Nombre de lignes dans chacune des n partitions après redistribution sur `colonnes`."""
    tailles = (df.repartition(n, *colonnes).groupBy(F.spark_partition_id()).count()
                 .collect())
    return sorted(r["count"] for r in tailles)


def main():
    conf = charger_conf()
    spark = creer_spark(conf, "benchmark")
    spark.sparkContext.setLogLevel("WARN")

    produits = (spark.read.parquet(f"{conf['datalake']}/silver/produits")
                     .where("est_courante").select("product_id", "family").cache())
    produits.count()
    csv = f"{BENCH}/commandes_csv"

    # ---------- Préparation : copies Parquet avec 3 compressions ----------
    print("\n=== COMPRESSION ET FORMAT ===")
    brut = spark.read.option("header", True).csv(csv)
    for codec in ["none", "snappy", "gzip"]:
        debut = time.time()
        brut.write.mode("overwrite").option("compression", codec).parquet(f"{BENCH}/commandes_parquet_{codec}")
        ecriture = time.time() - debut
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
        taille = fs.getContentSummary(spark._jvm.org.apache.hadoop.fs.Path(
            f"{BENCH}/commandes_parquet_{codec}")).getLength()
        print(f"[bench] parquet {codec:<7} taille={taille / 1e6:6.1f} Mo  écriture={ecriture:5.1f} s")
    taille_csv = fs.getContentSummary(spark._jvm.org.apache.hadoop.fs.Path(csv)).getLength()
    print(f"[bench] csv            taille={taille_csv / 1e6:6.1f} Mo")
    for codec in ["none", "snappy", "gzip"]:
        p = spark.read.parquet(f"{BENCH}/commandes_parquet_{codec}")
        mesurer(f"lecture parquet {codec} (somme d'une colonne)",
                lambda: p.agg(F.sum(F.col("quantity").cast("int"))).collect())

    # ---------- Diagnostic du skew ----------
    print("\n=== DIAGNOSTIC DU DESEQUILIBRE (SKEW) ===")
    parquet = spark.read.parquet(f"{BENCH}/commandes_parquet_snappy")
    valides = commandes_valides(parquet)
    par_produit = valides.groupBy("product_id").count()
    st = par_produit.agg(F.max("count").alias("max"), F.percentile_approx("count", 0.5).alias("med")).first()
    print(f"[bench] lignes par produit : max={st['max']}  médiane={st['med']}  ratio max/médiane={st['max'] / st['med']:.0f}")
    t = tailles_partitions(valides, ["product_id"], 8)
    print(f"[bench] 8 partitions par product_id : {t}  ratio max/médiane={t[-1] / statistics.median(t):.1f}")
    sel = valides.withColumn("sel", (F.rand(42) * 8).cast("int"))
    t = tailles_partitions(sel, ["product_id", "sel"], 8)
    print(f"[bench] 8 partitions par (product_id, sel) : {t}  ratio max/médiane={t[-1] / statistics.median(t):.1f}")

    # ---------- Versions de l'indicateur ----------
    print("\n=== INDICATEUR : CA PAR PAYS ET FAMILLE ===")
    regler(spark, aqe=False, broadcast=False, partitions=200)
    naif = lambda: commandes_valides(spark.read.option("header", True).option("inferSchema", True).csv(csv))
    mesurer("1. naïf : CSV + inferSchema, 200 partitions", lambda: executer(indicateur(naif(), produits)))
    print("\n--- plan d'exécution de la version naïve ---")
    indicateur(naif(), produits).explain("formatted")

    mesurer("2. Parquet snappy, 200 partitions", lambda: executer(indicateur(valides, produits)))

    for n in [64, 16, 8, 4]:
        regler(spark, aqe=False, broadcast=False, partitions=n)
        mesurer(f"3. Parquet, {n} partitions", lambda: executer(indicateur(valides, produits)))

    regler(spark, aqe=False, broadcast=False, partitions=8)

    def sale():
        # Méthode A : chaque commande reçoit un « sel » aléatoire entre 0 et 7 ; le catalogue
        # est recopié 8 fois, une fois par valeur de sel. Les lignes de P00042 sont ainsi
        # réparties sur 8 partitions au lieu d'une.
        cmd = valides.withColumn("sel", (F.rand(42) * 8).cast("int"))
        prd = produits.crossJoin(spark.range(8).withColumnRenamed("id", "sel"))
        return (cmd.join(prd, ["product_id", "sel"])
                   .groupBy("country", "family").agg(F.sum("montant").alias("ca_eur")))
    mesurer("4. skew méthode A : salage (8 sels), 8 partitions", lambda: executer(sale()))
    print("\n--- plan d'exécution avec salage ---")
    sale().explain("formatted")

    regler(spark, aqe=True, broadcast=False, partitions=8)
    mesurer("5. skew méthode B : AQE skewJoin, 8 partitions", lambda: executer(indicateur(valides, produits)))

    regler(spark, aqe=True, broadcast=True, partitions=8)
    mesurer("6. jointure broadcast du catalogue", lambda: executer(indicateur(valides, produits)))
    print("\n--- plan d'exécution avec broadcast ---")
    indicateur(valides, produits).explain("formatted")

    # ---------- Cache ----------
    print("\n=== CACHE : DEUX INDICATEURS SUR LA MEME JOINTURE ===")
    def deux_indicateurs(avec_cache, source=None):
        jointure = (source if source is not None else valides).join(produits, "product_id")
        if avec_cache:
            jointure = jointure.cache()
        executer(jointure.groupBy("country", "family").agg(F.sum("montant")))
        executer(jointure.groupBy("family").agg(F.count("*"), F.avg("montant")))
        if avec_cache:
            jointure.unpersist()
    mesurer("7a. deux indicateurs, source Parquet, sans cache", lambda: deux_indicateurs(False))
    mesurer("7b. deux indicateurs, source Parquet, avec cache", lambda: deux_indicateurs(True))
    # Même test quand la source est coûteuse à relire (CSV avec inférence du schéma)
    mesurer("7c. deux indicateurs, source CSV, sans cache", lambda: deux_indicateurs(False, naif()))
    mesurer("7d. deux indicateurs, source CSV, avec cache", lambda: deux_indicateurs(True, naif()))

    print("\n=== RECAPITULATIF ===")
    for nom, d in resultats:
        print(f"[bench] {nom:<55} {d:6.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()