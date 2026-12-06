"""Tests du découpage des logs web (src/silver_logs.py)."""
import datetime

from pyspark.sql import functions as F

from silver_logs import decouper, regles
from qualite import MOTIF, separer

LIGNE_OK = ('203.0.113.12 - - [07/Jan/2026:14:21:03 +0100] "GET /catalogue/produit/P00042 HTTP/1.1" '
            '404 5123 "-" "Mozilla/5.0 (X11; Linux x86_64)" 84')
LIGNE_ISO = ('203.0.113.12 - - [2026-01-03 11:53:24] "GET / HTTP/1.1" '
             '200 10 "https://www.google.com/" "Mozilla/5.0" 12')


def lignes(spark, *valeurs):
    return spark.createDataFrame([(v,) for v in valeurs], "ligne string")


def heure_paris(df):
    """Horodatage affiché à l'heure de Paris (fuseau de la session Spark), en texte."""
    return df.select(F.date_format("horodatage", "yyyy-MM-dd HH:mm:ss")).first()[0]


def test_decoupe_une_ligne_apache(spark):
    r = decouper(lignes(spark, LIGNE_OK)).first()
    assert r.ip == "203.0.113.12"
    assert r.methode == "GET" and r.url == "/catalogue/produit/P00042"
    assert r.statut == 404 and r.taille_octets == 5123 and r.temps_reponse_ms == 84
    assert r.referer is None                      # "-" devient vide
    assert r.jour == datetime.date(2026, 1, 7)
    assert heure_paris(decouper(lignes(spark, LIGNE_OK))) == "2026-01-07 14:21:03"


def test_lit_aussi_le_format_de_date_iso(spark):
    assert heure_paris(decouper(lignes(spark, LIGNE_ISO))) == "2026-01-03 11:53:24"


def test_rejette_les_lignes_vides_et_coupees(spark):
    df = decouper(lignes(spark, LIGNE_OK, "", "192.0.2.7 - - [01/Jan/2026:"))
    propres, rejets = separer(df, regles())
    assert propres.count() == 1
    assert sorted(r[MOTIF] for r in rejets.collect()) == ["format_invalide", "ligne_vide"]