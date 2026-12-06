"""Streaming des capteurs : agrégats par fenêtre de temps et alertes sur seuil.

Source  : /datalake/landing/capteurs, où tools/stream_replay.py dépose un fichier
          JSON Lines toutes les 5 secondes (Kafka est hors périmètre).
Sorties : /datalake/gold/capteurs_agregats   moyenne, min, max par machine, mesure et minute
          /datalake/gold/capteurs_alertes    une ligne par mesure au-delà de son seuil
          /datalake/rejects/capteurs         lignes JSON illisibles
Reprise : /checkpoints/capteurs_*            état de chaque requête, pour reprendre après un arrêt

Lancement (s'arrête tout seul après la durée indiquée, en secondes) :
    docker exec spark-client spark-submit src/streaming_capteurs.py 180
"""
import sys

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from commun import charger_conf, creer_spark

# Seuils d'alerte fixés par l'énoncé
SEUILS = {"temperature": 85.0, "vibration": 12.0, "pression": 8.0}

# Retard mesuré sur J1 entre l'heure de mesure (event_time) et l'heure d'arrivée
# du fichier : médiane 2,6 s, 99e centile 174 s, maximum 299,6 s.
# Un watermark de 5 minutes accepte tous les retards observés.
WATERMARK = "5 minutes"
FENETRE = "1 minute"

# Schéma explicite : en streaming, Spark ne peut pas deviner le schéma.
# value est lue en texte : certaines valeurs arrivent entre guillemets ("58.14").
SCHEMA = StructType([StructField(c, StringType()) for c in
                     ["event_id", "sensor_id", "machine_id", "site", "country",
                      "metric", "value", "unit", "event_time"]]
                    + [StructField("_ligne_invalide", StringType())])


def lire_flux(spark, conf, fichiers_par_lot):
    return (spark.readStream
            .schema(SCHEMA)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_ligne_invalide")
            .option("maxFilesPerTrigger", fichiers_par_lot)
            .json(conf["landing_dir_capteurs"]))


def preparer(flux):
    """Typage, puis déduplication des événements reçus plusieurs fois."""
    return (flux
            .where(F.col("_ligne_invalide").isNull())
            .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
            .withColumn("value", F.col("value").cast("double"))
            .where(F.col("event_time").isNotNull() & F.col("value").isNotNull())
            # Le watermark dit jusqu'à quand attendre un événement en retard.
            # Il borne aussi la mémoire : Spark oublie les identifiants trop anciens.
            .withWatermark("event_time", WATERMARK)
            # Un même event_id reçu deux fois n'est gardé qu'une fois
            .dropDuplicatesWithinWatermark(["event_id"]))


def main():
    duree = int(sys.argv[1]) if len(sys.argv) > 1 else 180
    conf = charger_conf()
    base, cp = conf["datalake"], "hdfs://namenode:8020/checkpoints"
    spark = creer_spark(conf, "streaming-capteurs")
    spark.sparkContext.setLogLevel("WARN")

    flux = lire_flux(spark, conf, fichiers_par_lot=12)
    evenements = preparer(flux)

    # 1. Agrégats par fenêtre d'une minute. Mode append : une fenêtre n'est écrite
    #    qu'une fois définitive, quand le watermark l'a dépassée.
    agregats = (evenements
                .groupBy(F.window("event_time", FENETRE), "site", "machine_id", "metric", "unit")
                .agg(F.count("*").alias("nb_mesures"),
                     F.round(F.avg("value"), 2).alias("moyenne"),
                     F.min("value").alias("minimum"),
                     F.max("value").alias("maximum"))
                .select(F.col("window.start").alias("debut_fenetre"),
                        F.col("window.end").alias("fin_fenetre"),
                        "site", "machine_id", "metric", "unit",
                        "nb_mesures", "moyenne", "minimum", "maximum"))

    # 2. Alertes : chaque mesure au-delà du seuil de sa métrique
    seuil = F.create_map(*[F.lit(x) for kv in SEUILS.items() for x in kv])[F.col("metric")]
    alertes = (evenements
               .withColumn("seuil", seuil)
               .where(F.col("value") > F.col("seuil"))
               .select("event_id", "event_time", "site", "machine_id", "sensor_id",
                       "metric", "value", "unit", "seuil"))

    # 3. Lignes illisibles, gardées pour analyse. On sélectionne aussi event_id :
    #    Spark refuse une requête qui ne lit que la colonne des lignes invalides.
    illisibles = (flux.where(F.col("_ligne_invalide").isNotNull())
                      .select("_ligne_invalide", "event_id",
                              F.current_timestamp().alias("_rejete_le")))

    # Écriture idempotente : le puits « fichiers » et le checkpoint notent quels
    # fichiers d'entrée et quels lots ont déjà été écrits. Après un arrêt, Spark
    # reprend au lot suivant sans rien réécrire ni rien perdre (exactly-once).
    def demarrer(df, nom, couche, mode="append"):
        return (df.writeStream
                  .format("parquet")
                  .outputMode(mode)
                  .option("path", f"{base}/{couche}/capteurs{nom}")
                  .option("checkpointLocation", f"{cp}/capteurs{nom}")
                  .trigger(processingTime="10 seconds")
                  .queryName(f"capteurs{nom}")
                  .start())

    requetes = [demarrer(agregats, "_agregats", "gold"),
                demarrer(alertes, "_alertes", "gold"),
                demarrer(illisibles, "", "rejects")]
    print(f"[streaming] 3 requêtes démarrées, arrêt automatique dans {duree} s")
    spark.streams.awaitAnyTermination(duree)
    for q in requetes:
        p = q.lastProgress
        if p:
            print(f"[streaming] {q.name:<18} dernier lot n°{p['batchId']}, "
                  f"watermark={p.get('eventTime', {}).get('watermark', '-')}")
        q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
