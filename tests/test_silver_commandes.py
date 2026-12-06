"""Tests des règles métier des commandes (src/silver_commandes.py)."""
from pyspark.sql import functions as F

from silver_commandes import (COLONNES, dedupliquer_commandes, normaliser,
                              recuperer_point_virgule)

SCHEMA = ", ".join(f"{c} string" for c in COLONNES) + ", _ligne_invalide string, _fichier_source string"


def commande(**valeurs):
    base = dict(order_id="ORD1", order_ts="2026-01-15T10:00:00", customer_id="C1", product_id="P1",
                quantity="2", unit_price_eur="10.50", country="FR", warehouse_id="WH-FR-01",
                channel="web", status="COMPLETED", _ligne_invalide=None, _fichier_source="f1")
    base.update(valeurs)
    return tuple(base[c] for c in COLONNES + ["_ligne_invalide", "_fichier_source"])


def preparer(spark, *lignes):
    return normaliser(spark.createDataFrame(list(lignes), SCHEMA), "2026-02-01")


def test_quatre_formats_de_date_sont_lus(spark):
    dates = ["2026-01-15T10:00:00", "2026-01-15 10:00:00", "15/01/2026 10:00:00", "1768467600000"]
    df = preparer(spark, *[commande(order_ts=d) for d in dates])
    # Lu à l'heure de Paris (fuseau de la session Spark), comparé en texte
    lues = [r[0] for r in df.select(F.date_format("order_ts_lu", "yyyy-MM-dd HH:mm")).collect()]
    assert lues == ["2026-01-15 10:00"] * 4


def test_date_illisible_devient_vide(spark):
    assert preparer(spark, commande(order_ts="hier")).first().order_ts_lu is None


def test_pays_ramenes_au_code_iso(spark):
    pays = [" fr ", "France", "FRA", "Deutschland", "España"]
    df = preparer(spark, *[commande(country=p) for p in pays])
    assert [r.country for r in df.collect()] == ["FR", "FR", "FR", "DE", "ES"]


def test_decision_2_pays_deduit_de_l_entrepot(spark):
    r = preparer(spark, commande(country=None, warehouse_id="WH-DE-02")).first()
    assert r.country == "DE" and r.pays_deduit


def test_prix_exact_au_centime(spark):
    r = preparer(spark, commande(unit_price_eur="0.10")).first()
    assert str(r.prix_lu) == "0.10"


def test_ligne_avec_point_virgule_recuperee(spark):
    brute = "ORD9;2026-01-15T10:00:00;C1;P1;3;5.00;IT;WH-IT-01;edi;SHIPPED"
    df = spark.createDataFrame([commande(order_id=brute, order_ts=None, customer_id=None,
                                         _ligne_invalide=brute)], SCHEMA)
    r = recuperer_point_virgule(df).first()
    assert r.order_id == "ORD9" and r.quantity == "3" and r.status == "SHIPPED"
    assert r.separateur_corrige and r._ligne_invalide is None


def test_decision_3_statut_le_plus_avance_garde(spark):
    df = preparer(spark,
                  commande(order_id="A", status="SHIPPED"), commande(order_id="A", status="RETURNED"),
                  commande(order_id="B", status="COMPLETED"), commande(order_id="B", status="CANCELLED"),
                  commande(order_id="C"), commande(order_id="C"))
    unique, nb = dedupliquer_commandes(df)
    assert nb == 3
    assert {r.order_id: r.status for r in unique.collect()} == {
        "A": "RETURNED", "B": "CANCELLED", "C": "COMPLETED"}