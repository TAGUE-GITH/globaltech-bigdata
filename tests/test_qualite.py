"""Tests des outils communs du Silver (src/qualite.py)."""
from pyspark.sql import functions as F

from qualite import MOTIF, dedupliquer, pseudonymiser, separer


def test_separer_donne_le_motif_de_la_premiere_regle_enfreinte(spark):
    df = spark.createDataFrame([(1, -5), (2, None), (3, 10)], "id int, qte int")
    regles = [("quantite_manquante", F.col("qte").isNull()),
              ("quantite_negative", F.col("qte") < 0)]
    propres, rejets = separer(df, regles)
    assert [r.id for r in propres.collect()] == [3]
    motifs = {r.id: r[MOTIF] for r in rejets.collect()}
    assert motifs == {1: "quantite_negative", 2: "quantite_manquante"}


def test_separer_conserve_toutes_les_lignes(spark):
    """Aucune ligne ne se perd : propres + rejets = total."""
    df = spark.range(100).withColumnRenamed("id", "n")
    propres, rejets = separer(df, [("pair", F.col("n") % 2 == 0)])
    assert propres.count() + rejets.count() == 100


def test_separer_sans_regle_enfreinte(spark):
    df = spark.createDataFrame([(1,), (2,)], "id int")
    propres, rejets = separer(df, [("jamais", F.lit(False))])
    assert propres.count() == 2 and rejets.count() == 0


def test_dedupliquer_compte_les_doublons(spark):
    df = spark.createDataFrame([("A", 1), ("A", 1), ("B", 2), ("A", 1)], "k string, v int")
    unique, nb = dedupliquer(df, ["k", "v"])
    assert unique.count() == 2 and nb == 2


def test_pseudonymiser_est_stable_et_masque_la_valeur(spark):
    df = spark.createDataFrame([("alice@mail.fr",), ("alice@mail.fr",), ("bob@mail.fr",)], "email string")
    res = [r.e for r in df.select(pseudonymiser("email", "sel").alias("e")).collect()]
    assert res[0] == res[1]              # même valeur -> même empreinte
    assert res[0] != res[2]              # valeurs différentes -> empreintes différentes
    assert "alice" not in res[0]         # la valeur d'origine n'apparaît pas
    assert len(res[0]) == 64             # SHA-256 en hexadécimal


def test_pseudonymiser_depend_du_sel(spark):
    df = spark.createDataFrame([("alice@mail.fr",)], "email string")
    a = df.select(pseudonymiser("email", "sel1")).first()[0]
    b = df.select(pseudonymiser("email", "sel2")).first()[0]
    assert a != b


def test_pseudonymiser_garde_les_valeurs_vides(spark):
    df = spark.createDataFrame([(None,)], "email string")
    assert df.select(pseudonymiser("email", "sel")).first()[0] is None