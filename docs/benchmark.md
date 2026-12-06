\# Benchmark et performance (Lot 7, volet Spark)



Programme : `src/benchmark.py`. Données : `/datalake/bench/commandes\_csv`, l'échantillon J1 recopié 20 fois (2 millions de commandes, 175 Mo), préparé par `tools/preparer\_bench.sh`.



```powershell

docker exec namenode bash /opt/project/tools/preparer\_bench.sh

docker exec spark-client spark-submit src/benchmark.py

```



\*\*Indicateur mesuré :\*\* chiffre d'affaires par pays et par famille de produits = les commandes jointes au catalogue des produits (versions courantes). Chaque variante est exécutée 3 fois ; on garde la meilleure durée. Le calcul est lancé avec le format `noop`, qui exécute tout sans écrire de résultat : on mesure le calcul seul.



Mesures du 6 décembre 2026 sur le cluster du projet (2 NodeManagers, 2 exécuteurs d'1 cœur et 1 Go).



\## 1. Résultats : du naïf à l'optimisé



| Version | Durée | Gain par rapport au naïf |

|---|---|---|

| 1. \*\*Naïf\*\* : CSV avec `inferSchema`, 200 partitions, jointure triée (sort-merge) | \*\*8,7 s\*\* | référence |

| 2. Format Parquet compressé Snappy | 4,0 s | ×2,2 |

| 3. + 8 partitions de shuffle au lieu de 200 | 1,6 s | ×5,4 |

| 4. + skew, méthode A : salage | 1,9 s | ×4,6 |

| 5. + skew, méthode B : AQE `skewJoin` | 1,5 s | ×5,8 |

| 6. \*\*Optimisé\*\* : jointure broadcast du catalogue | \*\*0,8 s\*\* | \*\*×10,9\*\* |



\### Leviers classés par impact



| Rang | Levier | Effet mesuré | Pourquoi |

|---|---|---|---|

| 1 | Nombre de partitions | 4,0 s → 1,6 s | 200 tâches pour 2 cœurs : le coût de lancement de 200 petites tâches dépasse le calcul |

| 2 | Format Parquet | 8,7 s → 4,0 s | Plus d'inférence de schéma (une lecture complète en moins), lecture des seules colonnes utiles, fichiers 4 fois plus petits |

| 3 | Jointure broadcast | 1,6 s → 0,8 s | Le catalogue (500 produits) est copié sur chaque exécuteur : les 2 millions de commandes ne sont plus redistribuées sur le réseau, ni triées |

| 4 | Correction du skew | 1,6 s → 1,5 s (AQE) ou 1,9 s (salage) | Peu d'effet à ce volume : voir la section 4 |



\## 2. Format et compression



| Format | Taille | Écriture | Lecture (somme d'une colonne) |

|---|---|---|---|

| CSV | 175,0 Mo | | |

| Parquet sans compression | 95,6 Mo | 6,0 s | 0,3 s |

| \*\*Parquet Snappy\*\* | \*\*41,4 Mo\*\* | \*\*4,1 s\*\* | \*\*0,2 s\*\* |

| Parquet Gzip | 26,9 Mo | 5,6 s | 0,2 s |



\- Parquet sans compression prend déjà 45 % de place en moins que le CSV : les valeurs sont rangées par colonne et encodées (une colonne `status` à 4 valeurs se code en quelques bits).

\- \*\*Snappy\*\* est retenu : 4,2 fois plus petit que le CSV, l'écriture la plus rapide. Gzip gagne encore 35 % de place mais écrit 37 % plus lentement ; il conviendrait à des archives rarement écrites.

\- Avec la réplication 3, 1 Mo gagné représente 3 Mo de disque économisés.



\## 3. Nombre de partitions : justifié par la mesure



| Partitions de shuffle | 200 (défaut) | 64 | 16 | \*\*8\*\* | 4 |

|---|---|---|---|---|---|

| Durée | 4,0 s | 2,2 s | 1,6 s | \*\*1,6 s\*\* | 1,7 s |



Le cluster offre 2 cœurs d'exécution. En dessous de 16 partitions, le gain s'arrête ; à 4, il remonte légèrement (moins de parallélisme et des tâches plus grosses). \*\*8 partitions\*\* est retenu : 4 tâches par cœur, assez pour équilibrer la charge, et c'est la valeur de `shuffle\_partitions` dans `conf/app.json`. Sur les vraies livraisons (environ 2 fois plus de données), la même règle donnerait 8 à 16.



\## 4. Déséquilibre de clé (skew)



\### Diagnostic



| Mesure | Valeur |

|---|---|

| Lignes par produit : maximum (P00042) | 477 040 |

| Lignes par produit : médiane | 1 520 |

| \*\*Ratio max / médiane\*\* | \*\*314\*\* |

| Tailles des 8 partitions après redistribution par `product\_id` | de 117 540 à \*\*596 500\*\* lignes, ratio max / médiane = \*\*3,1\*\* |



Dans une jointure triée, toutes les commandes d'un même produit vont dans la même partition : la tâche qui reçoit P00042 traite 3 fois plus de lignes que la tâche médiane, et les autres l'attendent.



\### Méthode A : salage



On ajoute à chaque commande un « sel » aléatoire entre 0 et 7, et on recopie le catalogue 8 fois (une fois par sel). La jointure se fait sur (produit, sel) : les commandes de P00042 sont réparties sur 8 partitions au lieu d'une.



| | Sans salage | Avec salage |

|---|---|---|

| Ratio max / médiane des partitions | 3,1 | \*\*1,4\*\* |

| Durée | 1,6 s | 1,9 s |



Le déséquilibre est corrigé, mais la durée augmente un peu : recopier le catalogue 8 fois et ajouter une colonne coûte plus que ce que l'équilibrage fait gagner à ce volume.



\### Méthode B : AQE (Adaptive Query Execution)



Spark mesure la taille réelle des partitions pendant l'exécution, détecte celles qui sont anormalement grosses et les découpe automatiquement.



| | Sans AQE | Avec AQE skewJoin |

|---|---|---|

| Durée | 1,6 s | \*\*1,5 s\*\* |

| Code à écrire | | aucun : deux réglages (`spark.sql.adaptive.enabled`, `spark.sql.adaptive.skewJoin.enabled`) |



\### Comparaison des deux méthodes



| Critère | Salage | AQE |

|---|---|---|

| Durée mesurée | 1,9 s | 1,5 s |

| Équilibre des partitions | ratio 3,1 → 1,4 | automatique |

| Code | requête modifiée, catalogue recopié | aucun |

| Fonctionne | toujours, y compris sans AQE | seulement si la partition dépasse les seuils d'AQE (256 Mo et 5 fois la médiane par défaut) |



À notre volume, la partition de P00042 (environ 600 000 lignes, quelques Mo) reste sous les seuils d'AQE : son gain vient surtout de la fusion des petites partitions. Le salage reste la méthode à connaître pour les gros volumes. \*\*Mais la meilleure correction ici est le broadcast\*\* (0,8 s) : quand un côté de la jointure est petit, on ne redistribue plus rien, donc il n'y a plus de partition déséquilibrée.



\## 5. Cache : justifié par la mesure



Deux indicateurs calculés sur la même jointure, avec et sans `cache()` :



| Source | Sans cache | Avec cache | Conclusion |

|---|---|---|---|

| Parquet | 1,6 s | 2,4 s | Le cache \*\*ralentit\*\* : relire du Parquet coûte moins cher que mettre en mémoire |

| CSV avec `inferSchema` | 6,9 s | \*\*5,7 s\*\* | Le cache \*\*accélère\*\* de 17 % : relire et réinterpréter le CSV coûte cher |



\*\*Règle retenue :\*\* on ne met en cache que ce qui est coûteux à recalculer et réutilisé au moins deux fois. C'est le cas dans `src/qualite.py` (`separer` : le résultat des règles qualité est relu pour les propres et pour les rejets) et dans `src/gold.py` (la table de faits sert à 8 indicateurs). Ce n'est pas le cas d'une simple lecture Parquet.



\## 6. Trois plans d'exécution commentés (`explain`)



\### Version naïve



```

\* HashAggregate (19)                     <- agrégation finale par (pays, famille)

+- Exchange (18)                         <- shuffle n°2 : regroupe les sommes partielles

&#x20;  +- \* HashAggregate (17)               <- sommes partielles dans chaque partition

&#x20;     +- \* Project (16)

&#x20;        +- \* SortMergeJoin Inner (15)   <- jointure triée : les deux côtés doivent être triés

&#x20;           :- \* Sort (5)                <- tri des 2 millions de commandes

&#x20;           :  +- Exchange (4)           <- shuffle n°1 : commandes redistribuées par product\_id

&#x20;           :     +- Project, Filter

&#x20;           :        +- Scan csv (1)     <- lecture du CSV (après une passe d'inférence du schéma)

&#x20;           +- \* Sort (14)

&#x20;              +- Exchange (13)          <- le catalogue est lui aussi redistribué

&#x20;                 +- InMemoryTableScan   <- catalogue en cache

```



Coûts visibles : lecture CSV, \*\*deux shuffles\*\* dont un sur les 2 millions de commandes, deux tris. C'est dans le shuffle n°1 que se crée le déséquilibre : toutes les lignes de P00042 vont dans la même partition.



\### Version avec salage



```

\* SortMergeJoin Inner (20)               <- jointure sur (product\_id, sel)

:- \* Sort (7)

+- \* Sort (19)

&#x20;  +- Exchange (18)

&#x20;     +- CartesianProduct Inner (17)     <- catalogue × 8 sels = 4 000 lignes

&#x20;        :- \* Filter (14)

&#x20;        +- \* Range (15)                 <- les valeurs de sel 0 à 7

```



Même structure que la version naïve, plus un produit cartésien (le catalogue recopié 8 fois). Le shuffle répartit maintenant P00042 sur 8 partitions : c'est le coût de ce produit cartésien qui explique le temps légèrement supérieur.



\### Version optimisée (broadcast)



```

AdaptiveSparkPlan (17)                   <- AQE actif

+- HashAggregate (16)

&#x20;  +- Exchange (15)                      <- seul shuffle restant : quelques centaines de sommes partielles

&#x20;     +- HashAggregate (14)

&#x20;        +- BroadcastHashJoin Inner BuildRight (12)   <- jointure sans tri ni redistribution

&#x20;           :- Project (3)               <- commandes lues en Parquet, sur place

&#x20;           +- BroadcastExchange (11)    <- le catalogue (500 lignes) est envoyé à chaque exécuteur

```



Plus de `SortMergeJoin`, plus de `Sort`, plus de shuffle des commandes : chaque exécuteur joint ses commandes localement avec sa copie du catalogue. Il ne reste qu'un shuffle, minuscule (une somme partielle par pays et famille et par partition).



\## Limites



\- Volume modeste (175 Mo) : les coûts fixes (démarrage des tâches) pèsent lourd, ce qui explique l'impact du nombre de partitions et le faible effet des corrections du skew.

\- Cluster de 2 cœurs : les écarts de parallélisme seraient plus grands sur un vrai cluster.

\- Les mesures sont reproductibles : `src/benchmark.py` les refait toutes, et chaque durée est la meilleure de 3 essais. Le premier essai est souvent plus lent (démarrage) ; les suivants sont généralement à moins de 10 % l'un de l'autre.

