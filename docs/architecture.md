# Architecture de la plateforme

## Schéma d'ensemble

```mermaid
flowchart LR
    subgraph SOURCES["Sources (PC / livraisons J1, J2, J3)"]
        CSV["Commandes, produits, clients<br/>(CSV)"]
        LOG["Logs web<br/>(Apache combined)"]
        CAP["Capteurs<br/>(JSON Lines, 1 fichier / 5 s)"]
    end

    subgraph HDFS["HDFS : 1 NameNode, 3 DataNodes, réplication 3"]
        LAND["landing<br/>fichiers bruts"]
        BRZ["bronze<br/>Parquet brut, texte,<br/>partitionné par date d'ingestion"]
        SLV["silver<br/>typé, contrôlé, dédoublonné,<br/>SCD 2, pseudonymisé"]
        GLD["gold<br/>modèle en étoile,<br/>indicateurs, agrégats capteurs"]
        REJ["rejects<br/>lignes écartées + motif"]
        CHK["checkpoints<br/>état du streaming"]
    end

    subgraph YARN["YARN : 1 ResourceManager, 2 NodeManagers (4 Go, 2 cœurs chacun)"]
        SPK["Spark 3.5.9<br/>(batch et streaming)"]
        MR["MapReduce<br/>(Hadoop Streaming, Lot 6)"]
    end

    HIST["Spark History Server<br/>port 18080"]
    CLI["spark-client<br/>poste de lancement"]

    CSV -->|deposer_livraison.sh| LAND
    LOG -->|deposer_livraison.sh| LAND
    CAP -->|stream_replay.py| LAND
    LAND -->|bronze.py| BRZ
    BRZ -->|silver_*.py| SLV
    BRZ -.->|rejets| REJ
    SLV -->|gold.py| GLD
    LAND -->|streaming_capteurs.py| GLD
    LAND -.->|JSON illisibles| REJ
    SPK --- CHK
    CLI -->|spark-submit| SPK
    SPK -->|journaux d'exécution| HIST
```

**Légende :**

- Flèche pleine : flux de données, avec le programme qui le réalise.
- Flèche pointillée : lignes écartées, rangées avec leur motif dans `rejects`.
- Les blocs `HDFS` et `YARN` sont des conteneurs Docker (`docker-compose.yml`) ; tout tourne sur un seul PC.

## Composants

| Composant | Conteneur(s) | Rôle | Interface |
|---|---|---|---|
| NameNode | `namenode` | Annuaire de HDFS : sait où se trouve chaque bloc | http://localhost:9870 |
| DataNodes | `datanode1` à `datanode3` | Stockent les blocs ; données conservées dans 4 volumes Docker | |
| ResourceManager | `resourcemanager` | Distribue la mémoire et les cœurs aux traitements | http://localhost:8088 |
| NodeManagers | `nodemanager1`, `nodemanager2` | Exécutent les tâches Spark et MapReduce (4 Go, 2 cœurs chacun) | |
| Spark History Server | `spark-history` | Historique des traitements Spark terminés | http://localhost:18080 |
| Poste client | `spark-client` | Lance les traitements (`spark-submit`) ; son interface montre le traitement en cours | http://localhost:4040 |

## Choix d'architecture et justifications

| Choix | Justification | Détail |
|---|---|---|
| Images officielles `apache/hadoop:3.5.0` | Version du cours ; les images `bitnami` ne sont plus publiées | `docker-compose.yml` |
| Image Spark construite sur l'image Hadoop | Même Python 3.12 pour le pilote et les exécuteurs, condition de PySpark sur YARN | `docker/spark/Dockerfile` |
| 3 DataNodes au lieu de 2 | La réplication 3 exige 3 machines | `docs/erasure-coding.md` |
| Volumes Docker pour HDFS | Les données survivent à `docker compose down` | `docs/guide-relance.md` |
| Réplication 3 plutôt qu'erasure coding | Supporte 2 pannes ; l'erasure coding XOR-2-1 perd l'accès dès la 2e | `docs/erasure-coding.md` |
| Architecture Bronze / Silver / Gold | Imposée par l'énoncé ; chaque couche a ses droits et son quota | `docs/arborescence-hdfs.md` |
| Bronze en texte, sans perte | Rejouable, aucune valeur perdue par un typage | `docs/couche-bronze.md` |
| Date d'ingestion = date logique de la livraison | Rejeu sans doublon | `docs/couche-bronze.md` |
| Contrôles qualité en un seul passage | Une seule lecture des données quel que soit le nombre de règles | `docs/couche-silver.md` |
| Parquet Snappy, 8 partitions de shuffle | Mesurés : 4 fois plus petit que le CSV ; 8 partitions optimales pour 2 cœurs | `docs/benchmark.md` |
| Streaming sur fichiers HDFS, watermark 5 min | Kafka hors périmètre ; retard maximal mesuré 299,6 s | `docs/streaming.md` |

## Arborescence HDFS

```
/datalake
├── landing/{commandes, produits, clients, logs_web, capteurs}
├── bronze/{commandes, produits, clients, logs_web}
├── silver/{commandes, produits, clients, logs_web}
├── gold/{fait_commandes, dim_*, ind_*, capteurs_agregats, capteurs_alertes}
├── rejects/{commandes, produits, clients, logs_web, capteurs}
└── bench/                (jeux de test des Lots 6 et 7)
/checkpoints              (streaming)
/spark-logs               (Spark History Server)
```

Droits et quotas : `docs/arborescence-hdfs.md`.
