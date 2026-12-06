"""Configuration commune des tests : accès au dossier src et session Spark locale.

Les tests tournent en mode local (sur la machine qui les lance, sans cluster) :
ils vérifient la logique des fonctions sur de petits jeux de données écrits à la main.
"""
import os
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder
               .master("local[2]")
               .appName("tests")
               .config("spark.sql.shuffle.partitions", 2)
               .config("spark.sql.session.timeZone", "Europe/Paris")
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    yield session
    session.stop()