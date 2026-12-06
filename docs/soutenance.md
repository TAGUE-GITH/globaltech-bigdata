# Soutenance : 15 minutes de présentation, puis questions individuelles

## Déroulé

| Minutes | Partie | Qui | À montrer |
|---|---|---|---|
| 0:00 – 1:30 | Contexte, objectifs, équipe à trois et répartition des rôles | Ornelle | README sur GitHub |
| 1:30 – 3:30 | Architecture : schéma, 9 conteneurs, choix des images, réplication 3 | Franck | `docs/architecture.md` (schéma dessiné par GitHub) |
| 3:30 – 5:30 | **Démo 1** : le cluster tourne, un traitement Spark sur YARN | Franck | `docker compose ps`, puis `verif_cluster.py`, puis les ports 9870, 8088 et 18080 |
| 5:30 – 8:00 | Bronze et Silver : sans perte, rejeu, anomalies découvertes, les 3 décisions, égalité vérifiée, SCD 2, pseudonymisation | Sephora | `docs/anomalies-j1.md` ; **Démo 2** : `silver_commandes.py J1` et sa ligne d'égalité |
| 8:00 – 9:30 | Gold : étoile, prix à la date de commande, top N, moyenne mobile, incident web du 7 janvier | Sephora | `docs/couche-gold.md` |
| 9:30 – 11:00 | Streaming : watermark justifié, arrêt brutal et reprise, idempotence | Franck | **Démo 3** (préparée, voir plus bas) ou les résultats de `docs/streaming.md` |
| 11:00 – 12:30 | Performance : MapReduce contre Spark, du naïf à l'optimisé (8,7 s → 0,8 s), skew, cache | Sephora | `docs/benchmark.md` (tableau et plans d'exécution) |
| 12:30 – 14:00 | Qualité et exploitation : tests, CI verte, panne d'un DataNode, guide de relance en 6 min, runbook | Ornelle | Onglet *Actions* de GitHub, `docs/fiche-incident-datanode.md` |
| 14:00 – 15:00 | Limites et recul critique | Ornelle | Section 10 du rapport |

Chacun parle environ 5 minutes. Tenir le temps : répéter au moins une fois avec un chronomètre.

## Préparer les démonstrations (avant la soutenance)

Sur le PC qui présente, 30 minutes avant :

```powershell
cd globaltech-bigdata
git checkout main
git pull
docker compose up -d --build
# attendre 1 minute
docker exec spark-client spark-submit tools/verif_cluster.py
```

Si le cluster de ce PC n'a jamais traité J1, lancer la chaîne complète du README (environ 5 minutes).

Ouvrir à l'avance dans le navigateur : le dépôt GitHub, http://localhost:9870, http://localhost:8088, http://localhost:18080.

**Plan de secours :** si une démonstration échoue en direct, ne pas chercher à la réparer devant le jury. Montrer la capture correspondante et dire ce qu'elle prouve. Préparer ces captures avant : 3 DataNodes sur le port 9870, `verif-cluster` SUCCEEDED sur le port 8088, la ligne d'égalité du Silver, la coche verte de la CI, le schéma d'architecture.

### Démo 3 : streaming (2 fenêtres PowerShell)

```powershell
# Remise à zéro, avant de commencer
docker exec namenode bash -c "hdfs dfs -rm -r -f -skipTrash /datalake/landing/capteurs/* /checkpoints/capteurs* /datalake/gold/capteurs_* /datalake/rejects/capteurs"

# Fenêtre 1
docker exec spark-client spark-submit src/streaming_capteurs.py 120

# Fenêtre 2, dès que "3 requêtes démarrées" s'affiche
docker exec spark-client python3 tools/stream_replay.py --src /opt/project/data/echantillon/J1/capteurs --hdfs-dest /datalake/landing/capteurs --speed 10
```

Pendant le flux : montrer http://localhost:4040, onglet *Structured Streaming*.

## Questions probables, et réponses

L'énoncé prévient : chacun doit répondre sur **sa** partie **et** sur une partie qui n'est pas la sienne. Tout le monde révise tout ce tableau.

### Plateforme

| Question | Réponse |
|---|---|
| Pourquoi 3 DataNodes alors que l'énoncé en demande 2 ? | La réplication 3 exige 3 machines : chaque copie d'un bloc va sur un DataNode différent |
| Pourquoi ne pas avoir pris l'image officielle Spark ? | PySpark sur YARN exige la même version de Python sur le pilote et les exécuteurs. Les NodeManagers ont Python 3.12 ; en construisant Spark sur l'image Hadoop, tout le cluster a la même version |
| Combien de temps pour détecter un DataNode mort, et pourquoi ? | 10 min 30 : 2 × 300 s (délai de vérification) + 10 × 3 s (signaux de vie). Mesuré : 10 min 41. Ce délai évite de tout recopier à chaque redémarrage court |
| Que montre `fsck` pendant la panne ? | `HEALTHY` et 0 bloc manquant (tout reste lisible), mais 100 % des blocs sous-répliqués (2 copies sur 3) |
| Pourquoi pas l'erasure coding ? | Moitié moins de place (mesuré : ×1,51 contre ×3), mais avec XOR-2-1 les données sont illisibles dès la 2e panne, et la lecture passe de 1,7 s à 61,7 s pendant une panne |
| Pourquoi aucun quota sous 2 Go ? | Pour écrire même 6 octets, HDFS réserve un bloc entier × 3 copies = 384 Mo |

### Pipelines

| Question | Réponse |
|---|---|
| Comment garantissez-vous le rejeu sans doublon ? | La partition `date_ingestion` est la date logique de la livraison (J1 = 2026-02-01), et l'écriture `overwrite` en mode `dynamic` ne remplace que cette partition |
| Pourquoi tout garder en texte en Bronze ? | Typer ferait disparaître en `null` les valeurs mal formées : ce serait une perte. Le typage se fait en Silver, où les rejets sont tracés |
| Que veut dire « contrôles en un seul passage » ? | Toutes les règles sont combinées dans une seule expression ; Spark ne lit les données qu'une fois, quel que soit le nombre de règles |
| Comment le prix à la date de commande est-il calculé ? | Jointure avec la version du produit telle que `date_debut <= date_commande < date_fin`. P00042 : 49,22 € avant le 9 janvier, 43,62 € après |
| Pourquoi pseudonymiser et pas supprimer ? | L'empreinte permet encore de compter et de relier les lignes d'une même personne, sans l'identifier. Le sel empêche de retrouver les valeurs à partir d'une liste connue |
| Pourquoi un prix en `decimal` ? | Exact au centime ; un `double` donne 0,1 + 0,2 = 0,30000000000000004 |

### Streaming et performance

| Question | Réponse |
|---|---|
| Pourquoi un watermark de 5 minutes ? | Retard maximal mesuré entre mesure et arrivée : 299,6 s |
| Pourquoi les agrégats n'apparaissent pas tout de suite ? | Mode `append` : une fenêtre n'est écrite qu'une fois définitive, quand le watermark l'a dépassée. Les alertes, elles, sont immédiates |
| Comment prouvez-vous l'idempotence ? | Arrêt brutal, reprise, puis troisième démarrage sans nouvelle donnée : 60 alertes uniques et 27 lignes illisibles à chaque fois, exactement les valeurs calculées hors ligne |
| Pourquoi MapReduce est-il plus lent ? | Une JVM et un Python par tâche, écriture sur disque entre map et reduce, chaque ligne passe en texte entre Java et Python |
| Qu'est-ce que le skew et comment l'avez-vous mesuré ? | P00042 = 25 % des commandes ; ratio max / médiane = 314 par produit, 3,1 entre partitions. Corrigé par salage (ratio 1,4) et par AQE |
| Quel levier compte le plus ? | Le nombre de partitions (4,0 → 1,6 s), puis le format Parquet, puis le broadcast (0,8 s : plus aucun shuffle des commandes) |
| Le cache est-il toujours utile ? | Non : mesuré, il ralentit sur du Parquet et accélère de 17 % sur du CSV. On ne cache que ce qui est coûteux et réutilisé |

### Recul critique

À dire spontanément en conclusion, avant qu'on le demande :

- Les livraisons complètes J2 et J3 n'ont pas été testées ; le code les prévoit (en-têtes lus par livraison, historique recalculé), le runbook décrit la procédure.
- La table d'audit des exécutions n'a pas été réalisée.
- Le volume de test (175 Mo) surreprésente les coûts fixes dans le benchmark.
- En production : au moins 4 DataNodes, plusieurs racks, Kerberos, et le sel de pseudonymisation dans un coffre à secrets.
