# Rapport technique : plateforme Big Data de GlobalTech Industries

Module Big Data et traitement massif (Hadoop, MapReduce, Spark), année 2026-2027.
Groupe : Franck Tague, Sephora Tamko, Ornelle Kouaye. Rendu : 7 décembre 2026.

Ce rapport résume les choix et les résultats. Chaque section renvoie au document détaillé du dossier `docs/`, qui contient les mesures complètes et les commandes pour les reproduire.

## 1. Contexte et objectifs

GlobalTech Industries pilote sa chaîne logistique avec des fichiers dispersés et de qualité inégale. Nous avons construit un prototype de plateforme qui **collecte, nettoie, historise et analyse** cinq sources (commandes, produits, clients, logs web, capteurs) et les expose sous forme d'indicateurs fiables.

| Objectif de l'énoncé | Réalisation |
|---|---|
| Stockage distribué, tolérant aux pannes | HDFS, 3 DataNodes, réplication 3 ; panne simulée sans perte |
| Traitements Spark sur YARN | Tous les traitements tournent sur YARN, jamais en local |
| Données propres, historisées, tracées | Bronze / Silver / Gold, rejets avec motif, SCD type 2, colonnes de traçabilité |
| Indicateurs performants | 8 indicateurs ; benchmark de 8,7 s à 0,8 s |
| Flux de capteurs | Spark Structured Streaming avec watermark, déduplication et reprise |
| Testée, documentée, exploitable | 17 tests et CI, guide de relance validé par un tiers, runbook |

Toutes les mesures portent sur l'échantillon J1 du kit (100 000 commandes), ou sur ce même échantillon recopié 20 fois pour les mesures de performance. Les livraisons complètes J1, J2 et J3 n'avaient pas été reçues au moment du rendu.

## 2. Architecture

Schéma légendé et justification de chaque choix : [architecture.md](architecture.md).

```
Sources ─► HDFS /datalake : landing ─► bronze ─► silver ─► gold   (+ rejects, checkpoints)
                            Spark 3.5.9 sur YARN (batch et streaming)
```

## 3. Plateforme (Lots 1, 2 et volet HDFS du Lot 7)

### Cluster

Neuf conteneurs Docker : 1 NameNode, 3 DataNodes, 1 ResourceManager, 2 NodeManagers (4 Go et 2 cœurs chacun), un Spark History Server et un poste client.

| Choix | Justification |
|---|---|
| Images officielles `apache/hadoop:3.5.0` | Version du cours ; les images `bitnami` ne sont plus publiées |
| Image Spark construite sur l'image Hadoop | PySpark sur YARN exige la même version de Python sur le pilote et les exécuteurs (3.12.3 partout, vérifié) |
| 3 DataNodes au lieu de 2 | Une réplication de 3 exige 3 machines distinctes |
| `maximum-am-resource-percent` porté à 0,5 | À 0,1, 10 % de 8 Go ne suffisent pas au pilote Spark (environ 900 Mo) : le traitement resterait bloqué en `ACCEPTED` |
| Volumes Docker pour HDFS | Les données survivent à `docker compose down` (testé) |

**Reproductibilité :** le [guide de relance](guide-relance.md) a été suivi par un membre de l'équipe, sans aide : première installation, téléchargements compris, en **6 minutes** (objectif : moins de 10).

### Arborescence, droits, quotas

Détail : [arborescence-hdfs.md](arborescence-hdfs.md).

- `/datalake/{landing, bronze, silver, gold, rejects}`, plus `/checkpoints` et `/audit` hors des données métier.
- Droits : seuls les traitements écrivent ; `bronze` et `silver` (données personnelles) en `750`, `gold` lisible par les analystes en `755`. Vérifié avec un utilisateur fictif `analyste` : lecture de `gold` autorisée, `bronze` refusé.
- Quotas calculés à partir des volumes mesurés (0,8 Go par livraison estimée, × 3 livraisons, × 3 copies). Découverte : HDFS réserve 384 Mo (1 bloc × 3 copies) même pour un fichier de 6 octets, d'où aucun quota sous 2 Go.

### Réplication 3 contre erasure coding

Détail : [erasure-coding.md](erasure-coding.md). Même fichier de 18,6 Mo écrit des deux façons :

| | Réplication 3 | Erasure coding XOR-2-1 |
|---|---|---|
| Espace physique | ×3,00 | ×1,51 (49,7 % d'économie) |
| Lecture avec 1 DataNode arrêté | 1,7 s | 61,7 s (reconstruction par la parité) |
| Lecture avec 2 DataNodes arrêtés | réussie | **échec** |

**Décision :** réplication 3 sur notre cluster de 3 DataNodes, seule option qui supporte 2 pannes. L'erasure coding (RS-6-3) conviendrait à des archives froides sur un cluster d'au moins 9 DataNodes.

## 4. Pipelines de données (Lots 2, 3 et 4)

### Bronze : copie sans perte

Détail : [couche-bronze.md](couche-bronze.md).

- Toutes les colonnes restent en texte : typer en Bronze ferait disparaître les valeurs mal formées.
- Une ligne CSV au mauvais nombre de champs est conservée entière dans `_ligne_invalide`.
- Partition `date_ingestion` = date logique de la livraison, écriture `overwrite` en mode `dynamic` : **rejouer J1 remplace sa partition**, sans doublon (vérifié : mêmes totaux après rejeu).
- Contrôle automatique : 156 919 lignes reçues, 156 919 lignes en Bronze.

### Anomalies découvertes

L'énoncé ne les listait pas. `src/exploration.py` les a mesurées ; détail et décisions : [anomalies-j1.md](anomalies-j1.md). Principales :

| Anomalie (commandes) | Nombre |
|---|---|
| Doublons exacts | 1 000 |
| Même commande avec deux statuts | 199 |
| Dates dans 4 formats, dont `hier` et des millisecondes | 264 |
| Quantités nulles, négatives ou non numériques | 382 |
| Pays mal écrits (`France`, `FRA`, ` fr `) | 509 |
| Clients ou produits inconnus | 466 |
| **Produit P00042 : 25 % des commandes** | ratio max / médiane = **320** |

**Trois décisions d'équipe**, chacune justifiée : garder les 490 commandes de décembre (commandes enregistrées en retard) ; déduire le pays manquant de l'entrepôt (vérifié à 100 % sur les 100 635 commandes complètes) ; garder le statut le plus avancé (`SHIPPED` < `COMPLETED` < `RETURNED` < `CANCELLED`, l'annulation en dernier par prudence pour le chiffre d'affaires).

### Silver : données fiables

Détail : [couche-silver.md](couche-silver.md), [silver-produits.md](silver-produits.md), [silver-clients.md](silver-clients.md).

- **Contrôles en un seul passage** : toutes les règles sont combinées dans une seule expression (`coalesce` de `when`) ; Spark ne lit les données qu'une fois, quel que soit le nombre de règles.
- **Rejets avec motif**, au même format pour toutes les sources (motif, ligne en JSON, origine, date).
- **Corriger plutôt que rejeter** quand c'est sûr : formats de date, séparateur `;`, noms de pays, prix au format français.
- **SCD type 2** des produits : chaque version a une date de début et de fin ; l'historique est recalculé à partir de toutes les livraisons Bronze (J1 complète, J2 et J3 en delta).
- **Pseudonymisation** : prénom, nom, e-mail, téléphone et adresse IP remplacés par une empreinte SHA-256 salée. On peut encore compter et relier, sans identifier. Limite assumée : le sel est dans la configuration ; en production, il irait dans un coffre à secrets.

**Égalité propres + rejets + doublons = total, vérifiée automatiquement :**

| Source | Total | Propres | Rejets | Doublons |
|---|---|---|---|---|
| Commandes | 101 200 | 98 434 | 1 585 | 1 181 |
| Logs web | 50 000 | 49 809 | 191 | 0 |
| Produits | 592 | 581 | 2 | 9 |
| Clients | 5 127 | 5 000 | 0 | 127 |

Chaque programme s'arrête en erreur si l'égalité n'est pas respectée. Rejoués deux fois : mêmes nombres.

### Gold : modèle en étoile et indicateurs

Détail : [couche-gold.md](couche-gold.md) et [dictionnaire-donnees.md](dictionnaire-donnees.md).

- Étoile : `fait_commandes` autour de `dim_produit` (SCD 2), `dim_client`, `dim_date`, `dim_pays`.
- **Prix applicable à la date de commande** : jointure de chaque commande avec la version du produit telle que `date_debut <= date_commande < date_fin`. Résultat : 0 commande sans version. Exemple : P00042 vaut 49,22 € jusqu'au 9 janvier, puis 43,62 €.
- 8 indicateurs, dont les 4 imposés : top 5 des produits par pays (fenêtre `rank`), moyenne mobile du CA sur 7 jours (fenêtre `rowsBetween(-6, 0)`), prix applicable, taux d'erreurs web.
- **Incident web détecté** le 7 janvier 2026 à 13 h : 21,7 % de requêtes en erreur 5xx contre environ 1 % d'habitude (seuil : moyenne + 4 écarts-types). Invisible dans le taux quotidien (1,7 %) : la détection se fait heure par heure.
- CA total de J1 hors annulations : 111 007 357,72 €.

## 5. Streaming des capteurs (Lot 5)

Détail : [streaming.md](streaming.md).

| Paramètre | Valeur | Justification mesurée |
|---|---|---|
| Fenêtre | 1 minute, sur l'heure de mesure | Un retardataire est compté dans la bonne minute |
| Watermark | 5 minutes | Retard maximal observé : 299,6 s |
| Déduplication | `dropDuplicatesWithinWatermark(event_id)` | 202 événements reçus en double |
| Alertes | > 85 °C, > 12 mm/s, > 8 bar | Seuils de l'énoncé |
| Écriture | Parquet + checkpoint | Exactly-once |

**Preuve de reprise et d'idempotence :** traitement arrêté brutalement (`kill -9`) au milieu du flux, relancé, puis relancé une troisième fois sans nouvelle donnée. Résultat identique à chaque fois et égal à l'analyse hors ligne : 60 alertes uniques, 27 lignes illisibles, aucune fenêtre en double.

## 6. MapReduce contre Spark (Lot 6)

Détail : [mapreduce-vs-spark.md](mapreduce-vs-spark.md). CA par pays avec compteurs de lignes invalides, sur 2 millions de lignes :

| | MapReduce (Hadoop Streaming) | Spark |
|---|---|---|
| Résultats | identiques au centime, mêmes compteurs | |
| Durée | 100 s | 27 s (3,7 fois plus rapide) |
| Lignes lues | 2 024 060 | 2 024 060 |
| Code | 59 lignes, 3 fichiers | 41 lignes, 1 fichier |

MapReduce démarre une JVM et un Python par tâche, écrit sur disque entre map et reduce, et fait passer chaque ligne en texte entre Java et Python. Spark garde les données en mémoire et calcule dans son moteur.

## 7. Performance (Lot 7, volet Spark)

Détail, plans d'exécution commentés compris : [benchmark.md](benchmark.md). Indicateur : CA par pays et par famille, sur 2 millions de commandes.

| Version | Durée |
|---|---|
| Naïf : CSV + inférence du schéma, 200 partitions, jointure triée | 8,7 s |
| Parquet Snappy | 4,0 s |
| 8 partitions de shuffle (mesuré : 200, 64, 16, 8, 4) | 1,6 s |
| Skew, méthode A : salage | 1,9 s (ratio des partitions 3,1 → 1,4) |
| Skew, méthode B : AQE `skewJoin` | 1,5 s |
| **Optimisé : jointure broadcast** | **0,8 s (×10,9)** |

Leviers classés par impact : nombre de partitions, format, broadcast, correction du skew. Compression : Snappy retenu (4,2 fois plus petit que le CSV, écriture la plus rapide). Cache : il **ralentit** sur une source Parquet (1,6 → 2,4 s) et **accélère** sur une source CSV (6,9 → 5,7 s) ; on ne met en cache que ce qui est coûteux à recalculer et réutilisé.

## 8. Industrialisation (Lot 8)

| Exigence | Réalisation |
|---|---|
| Code en modules | `src/commun.py` (configuration, session Spark), `src/qualite.py` (outils Silver partagés), un programme par étape |
| Configuration externalisée | `conf/app.json` : chemins, dates des livraisons, sources, partitions, sel |
| Journalisation | Chaque programme affiche son bilan (`[bronze]`, `[silver]`, `[gold]`, `[streaming]`) ; historique Spark dans le History Server |
| Tests pytest | 17 tests sur les cas limites et les règles métier (décisions 2 et 3, pseudonymisation, formats de date, prix au centime) |
| CI | GitHub Actions lance les tests à chaque push : 18 tests réussis en 40 s |
| Panne d'un DataNode | Simulée et documentée dans une [fiche d'incident](fiche-incident-datanode.md) : aucune perte, détection en 10 min 41 pour 10 min 30 calculées (2 × 300 s + 10 × 3 s), retour à la normale 44 s après le redémarrage |
| Table d'audit des exécutions | **Non réalisée** (voir limites) |

## 9. Organisation

- Trois membres pour quatre rôles : répartition et justification dans le [README](../README.md).
- Tableau Kanban GitHub Projects ; une branche par tâche ; **toute modification passe par une Pull Request relue** par un autre membre (21 Pull Requests, numérotées 22 à 42 ; les numéros 1 à 21 sont les cartes du tableau).
- Historique Git : chaque membre a des commits à son nom sur des lots différents.
- Outils : l'usage d'un assistant d'IA (Claude) est toléré par l'énoncé ; nous l'avons utilisé pour préparer du code et des documents. Chaque membre a relu, exécuté et testé ce qu'il a commité, et l'équipe a pris elle-même les décisions (règles de nettoyage, rôles, compromis).

## 10. Limites et perspectives

| Limite | Conséquence | Piste |
|---|---|---|
| Livraisons complètes J2 et J3 non reçues | Chargement incrémental et changement de schéma non testés en réel (le code les prévoit : en-têtes lus par livraison, historique recalculé) | Les traiter avec le [runbook](runbook.md) dès réception |
| Dates logiques de J2 et J3 supposées | Partition erronée si la date réelle diffère | Vérifier `conf/app.json` à chaque livraison |
| Dédoublonnage des commandes par livraison | Une commande répétée entre J1 et J2 serait comptée deux fois | Dédoublonner sur toutes les partitions |
| Table d'audit des exécutions absente | Pas d'historique centralisé des volumes et durées | Écrire le bilan de chaque programme dans `/audit` |
| Volume de test modeste (175 Mo) | Coûts fixes surreprésentés dans le benchmark | Refaire les mesures sur les livraisons complètes |
| 3 DataNodes, 1 rack, pas de Kerberos | Après une panne, la 3e copie ne peut être recréée ; droits non sécurisés | 4 DataNodes ou plus, plusieurs racks, Kerberos |

## Annexe : reproduire les résultats

Toutes les commandes sont dans le [README](../README.md) (chaîne complète sur J1) et le [runbook](runbook.md). Les mesures de performance se reproduisent avec `tools/preparer_bench.sh`, `src/benchmark.py`, `tools/mapreduce/lancer_mapreduce.sh` et `tools/test_erasure_coding.sh`.
