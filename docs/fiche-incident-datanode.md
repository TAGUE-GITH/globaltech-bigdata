# Fiche d'incident : panne d'un DataNode

| Rubrique | Valeur |
|---|---|
| Date | 6 décembre 2026 |
| Composant | HDFS, DataNode `datanode3` (172.18.0.4) |
| Type | Panne simulée (arrêt brutal du conteneur), exercice du Lot 8 |
| Gravité | Moyenne : aucune perte ni indisponibilité de données, redondance dégradée |
| Durée | 11 min 02 s (de 20:31:37 à 20:42:39), dont 10 min 41 s avant détection |
| Rédigée par | Franck Tague |

Toutes les heures sont en heure de Paris. L'exercice a été réalisé deux fois : un premier essai exploratoire (vers 19 h 23), puis un essai chronométré (20 h 31).

## 1. Symptôme

Pendant l'exécution d'un traitement Spark, les journaux affichent des avertissements répétés :

```
WARN DataStreamer: Exception in createBlockOutputStream blk_1073742278_1454
java.net.NoRouteToHostException: No route to host
WARN DataStreamer: Excluding datanode DatanodeInfoWithStorage[172.18.0.4:9866,...]
```

Le traitement se termine pourtant normalement (`Cluster OK`). L'interface web du NameNode (port 9870) affiche encore 3 DataNodes vivants pendant 10 minutes, puis un DataNode passe dans la section *Dead*.

## 2. Hypothèses

| Hypothèse | Vérification | Retenue ? |
|---|---|---|
| Panne réseau générale du cluster | Les autres DataNodes et les NodeManagers répondent ; le traitement Spark aboutit | Non |
| Disque plein sur un DataNode | `dfsadmin -report` : 93 % d'espace libre sur chaque DataNode | Non |
| Un DataNode précis est arrêté ou injoignable | Toutes les erreurs visent la même adresse, 172.18.0.4:9866 = datanode3 | **Oui** |

## 3. Preuves

### État normal, avant la panne

```
$ hdfs fsck /datalake/bronze/commandes
Status: HEALTHY
 Number of data-nodes:  3
 Under-replicated blocks:       0 (0.0 %)
 Average block replication:     3.0
 Missing blocks:                0
```

### Pendant la panne, avant détection (20:31:37 à 20:42:18)

Deux minutes après l'arrêt, le NameNode croit encore les 3 DataNodes vivants. Seule la date du dernier contact de datanode3 trahit le problème :

```
$ hdfs dfsadmin -report          (à 20:33:08)
Live datanodes (3):
Name: 172.18.0.3:9866 (datanode2)   Last contact: 20:33:08
Name: 172.18.0.4:9866 (172.18.0.4)  Last contact: 20:31:37     <- plus de signal de vie
Name: 172.18.0.6:9866 (datanode1)   Last contact: 20:33:08
```

Les données restent lisibles : `hdfs dfs -count` renvoie les 2 fichiers (2 164 404 octets), et la lecture complète des fichiers Parquet renvoie bien 2 164 404 octets.

Le traitement Spark `tools/verif_cluster.py` (20:34:34 à 20:35:25) rencontre 5 fois `NoRouteToHostException` en écrivant dans HDFS. À chaque fois, le client HDFS **exclut** datanode3 et écrit sur les deux autres. Résultat : `Cluster OK`, 1 000 lignes écrites puis relues.

### Après détection

```
$ hdfs dfsadmin -report
Live datanodes (2):
Dead datanodes (1):
Name: 172.18.0.4:9866 (172.18.0.4)
Hostname: datanode3
Num of Blocks: 0
```

Détection mesurée par un relevé toutes les 10 secondes : datanode3 déclaré mort à **20:42:18**, soit 10 min 41 s après son dernier signal de vie.

État des blocs avec un DataNode mort depuis plusieurs minutes (essai exploratoire, relevé à 19:51:22) :

```
$ hdfs fsck /datalake/bronze/commandes
part-00000-....snappy.parquet: Under replicated ...blk_1073741891_1067.
  Target Replicas is 3 but found 2 live replica(s)
Status: HEALTHY
 Number of data-nodes:  2
 Under-replicated blocks:       2 (100.0 %)
 Average block replication:     2.0
 Missing blocks:                0
 Missing replicas:              2 (33.333332 %)

$ hdfs dfsadmin -report
 Under replicated blocks: 122        <- sur tout le cluster
 Missing blocks: 0
```

**Lecture de la sortie `fsck` :**

- `Status: HEALTHY` et `Missing blocks: 0` : aucune donnée perdue, tout est lisible.
- `Under-replicated blocks: 100 %` : chaque bloc n'a plus que 2 copies au lieu des 3 demandées.
- `Missing replicas: 33 %` : il manque une copie sur trois.
- `Blocks queued for replication: 0` : HDFS ne peut pas recréer la 3e copie, puisqu'il ne reste que 2 DataNodes pour une réplication de 3 (deux copies d'un même bloc ne vont jamais sur le même DataNode).

## 4. Cause

Arrêt brutal du conteneur `datanode3` (`docker stop datanode3`), qui simule la perte d'une machine du cluster.

**Pourquoi 10 min 41 s avant détection ?** Un DataNode envoie un signal de vie (*heartbeat*) toutes les 3 secondes. Le NameNode ne le déclare mort qu'après :

```
2 × dfs.namenode.heartbeat.recheck-interval + 10 × dfs.heartbeat.interval
= 2 × 300 s + 10 × 3 s = 630 s = 10 min 30 s
```

Valeurs lues dans la configuration du cluster (`hdfs getconf`). Les 11 secondes d'écart avec la mesure viennent de l'intervalle de vérification du NameNode et du pas de 10 secondes du relevé.

Ce délai est volontaire : il évite de déclarer mort, puis de recopier toutes ses données, un DataNode qui ne fait que redémarrer ou subir une coupure réseau de quelques secondes.

## 5. Correction

```
$ docker start datanode3          (à 20:42:39)
```

Au redémarrage, le DataNode se réenregistre auprès du NameNode et lui envoie la liste de ses blocs (*block report*). Ses données étaient intactes, dans son volume Docker `hdfs-datanode3`.

## 6. Validation

44 secondes après le redémarrage (20:43:23) :

```
$ hdfs dfsadmin -report
Live datanodes (3):
 Under replicated blocks: 0

$ hdfs fsck /datalake/bronze/commandes
Status: HEALTHY
 Number of data-nodes:  3
 Under-replicated blocks:       0 (0.0 %)
 Average block replication:     3.0
```

Retour à l'état initial. Le traitement Spark de vérification s'est terminé avec succès pendant la panne comme après.

## 7. Prévention et enseignements

| Constat | Action proposée |
|---|---|
| Avec 3 DataNodes et une réplication de 3, une panne laisse les blocs sous-répliqués **sans réparation possible** | En production : au moins 4 DataNodes pour une réplication de 3, afin que HDFS puisse recréer la 3e copie ailleurs |
| La panne n'est visible qu'après 10 min 30 | Surveiller la date du dernier contact (`Last contact`) et le compteur `Under replicated blocks`, et alerter au-delà d'une minute sans signal |
| Deux pannes simultanées laisseraient une seule copie | Ne pas descendre sous la réplication de 3 pour les couches Bronze et Silver, qui ne peuvent pas être recalculées sans les livraisons |
| Le client HDFS contourne seul un DataNode injoignable | Aucune action : c'est le comportement attendu, les traitements ne sont pas interrompus |
| Le délai de 10 min 30 évite des recopies inutiles | Le garder ; pour une démonstration, il peut être réduit avec `dfs.namenode.heartbeat.recheck-interval` |

**Commandes de diagnostic utiles** (à reporter dans le runbook) :

```powershell
docker exec namenode hdfs dfsadmin -report          # DataNodes vivants et morts, dernier contact
docker exec namenode hdfs fsck /datalake -blocks    # santé et réplication des blocs
docker compose ps                                   # état des conteneurs
docker compose logs datanode3                       # journaux d'un DataNode
```
