# GlobalTech Industries : plateforme Big Data

Prototype de plateforme Big Data pour le pilotage logistique et industriel de GlobalTech Industries : collecte, nettoyage, historisation et analyse des commandes, produits, clients, logs web et capteurs, sur **Hadoop 3.5.0 (HDFS, YARN)** et **Apache Spark 3.5.9**.

Projet du module Big Data et traitement massif, année 2026-2027. Rendu : 7 décembre 2026.

## Équipe

| Membre | Rôle | Lots principaux |
|---|---|---|
| Franck Tague | Architecte plateforme et streaming | 1 (cluster), 2 (Bronze), 5 (streaming), 7 (volet HDFS), 8 (panne) |
| Sephora Tamko | Data engineer batch et performance | 3 (Silver), 4 (Gold), 6 (MapReduce contre Spark), 7 (benchmark) |
| Ornelle Kouaye | Responsable qualité et delivery | 0 (cadrage), 3 (clients), 8 (tests, CI), 9 (documentation) |

Le groupe compte trois membres : les quatre rôles de l'énoncé sont répartis ainsi. Chaque Pull Request est relue par un autre membre. Suivi des tâches : tableau GitHub Projects « GlobalTech Big Data ».

## Architecture

```
Sources (CSV, logs, JSON)
   │  deposer_livraison.sh / stream_replay.py
   ▼
HDFS /datalake : landing ─► bronze ─► silver ─► gold        (+ rejects, checkpoints)
                 Spark 3.5 sur YARN (batch et streaming)
```

| Couche | Contenu | Programme |
|---|---|---|
| Bronze | Copie brute sans perte, Parquet, partitionnée par date d'ingestion, rejeu sans doublon | `src/bronze.py` |
| Silver | Typage, contrôles qualité en un passage, rejets avec motif, dédoublonnage, SCD type 2 des produits, pseudonymisation | `src/silver_*.py` |
| Gold | Modèle en étoile et 8 indicateurs | `src/gold.py` |
| Streaming | Agrégats par minute et alertes sur seuil des capteurs | `src/streaming_capteurs.py` |

Schéma détaillé et justification des choix : [docs/architecture.md](docs/architecture.md).

## Démarrage rapide

Prérequis : Docker Desktop (10 Go de mémoire au moins), Git, le kit étudiant v3.

```powershell
git clone https://github.com/TAGUE-GITH/globaltech-bigdata.git
cd globaltech-bigdata
# copier skeleton/data/echantillon du kit dans data/
docker compose up -d --build
docker exec spark-client spark-submit tools/verif_cluster.py      # doit afficher "Cluster OK"
```

Guide complet, validé par un tiers en 6 minutes : [docs/guide-relance.md](docs/guide-relance.md).

## Exécuter la chaîne complète sur J1

```powershell
docker exec namenode bash /opt/project/tools/init_hdfs.sh
docker exec namenode bash /opt/project/tools/deposer_livraison.sh J1
docker exec spark-client spark-submit src/bronze.py J1
docker exec spark-client spark-submit src/silver_logs.py J1
docker exec spark-client spark-submit src/silver_commandes.py J1
docker exec spark-client spark-submit src/silver_produits.py J1
docker exec spark-client spark-submit src/silver_clients.py J1
docker exec spark-client spark-submit src/gold.py
```

Livraisons suivantes, streaming et surveillance : [docs/runbook.md](docs/runbook.md).

## Résultats sur J1

| Étape | Résultat |
|---|---|
| Bronze | 156 919 lignes ingérées sans perte (4 sources), rejeu sans doublon |
| Silver commandes | 98 434 propres + 1 585 rejets + 1 181 doublons = 101 200 |
| Gold | CA hors annulations 111 007 357,72 € ; incident web détecté le 7 janvier à 13 h |
| Streaming | 60 alertes, identiques après un arrêt brutal et deux reprises |
| Panne d'un DataNode | Aucune perte ; détection en 10 min 41 (calcul : 10 min 30) |
| MapReduce contre Spark | Résultats identiques ; Spark 3,7 fois plus rapide |
| Benchmark | De 8,7 s (naïf) à 0,8 s (optimisé) sur le même indicateur |

## Structure du dépôt

```
conf/app.json             configuration externalisée (chemins, dates des livraisons, partitions)
docker/                   images Hadoop et Spark du projet
docker-compose.yml        cluster : NameNode, 3 DataNodes, YARN, Spark History Server, poste client
hadoop.env                configuration Hadoop (HDFS, YARN, MapReduce)
src/                      traitements Spark (Bronze, Silver, Gold, streaming, benchmark)
tests/                    tests pytest (lancés par la CI à chaque push)
tools/                    scripts d'exploitation (HDFS, dépôt, rejeu, MapReduce, erasure coding)
docs/                     documentation
.github/workflows/        pipeline CI
```

## Documentation

| Document | Contenu |
|---|---|
| [rapport-technique.md](docs/rapport-technique.md) | **Rapport technique** : choix justifiés et résultats, lot par lot |
| [architecture.md](docs/architecture.md) | Schéma légendé, composants, choix justifiés |
| [dictionnaire-donnees.md](docs/dictionnaire-donnees.md) | Toutes les tables, de la source au Gold, et les règles métier |
| [runbook.md](docs/runbook.md) | Exploitation : livraisons, streaming, surveillance, incidents |
| [guide-relance.md](docs/guide-relance.md) | Installer et relancer le cluster |
| [arborescence-hdfs.md](docs/arborescence-hdfs.md) | Arborescence, droits, quotas |
| [couche-bronze.md](docs/couche-bronze.md) | Ingestion sans perte et rejeu |
| [anomalies-j1.md](docs/anomalies-j1.md) | Anomalies mesurées et décisions de l'équipe |
| [couche-silver.md](docs/couche-silver.md), [silver-produits.md](docs/silver-produits.md), [silver-clients.md](docs/silver-clients.md) | Nettoyage, SCD type 2, pseudonymisation |
| [couche-gold.md](docs/couche-gold.md) | Modèle en étoile et indicateurs |
| [streaming.md](docs/streaming.md) | Capteurs : fenêtres, watermark, reprise |
| [mapreduce-vs-spark.md](docs/mapreduce-vs-spark.md) | Comparaison chiffrée |
| [benchmark.md](docs/benchmark.md) | Leviers de performance, skew, cache, plans d'exécution |
| [erasure-coding.md](docs/erasure-coding.md) | Réplication 3 contre erasure coding |
| [fiche-incident-datanode.md](docs/fiche-incident-datanode.md) | Panne d'un DataNode |

## Qualité

- Code en modules (`src/commun.py`, `src/qualite.py` partagés), configuration dans `conf/app.json`.
- Tests pytest sur les cas limites et les règles métier (`tests/`), lancés par GitHub Actions à chaque push.
- Toutes les modifications passent par une Pull Request relue.
