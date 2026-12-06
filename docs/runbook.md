# Runbook d'exploitation

Pour l'équipe qui reprend la plateforme. Toutes les commandes se lancent dans PowerShell (non administrateur), depuis le dossier du projet `globaltech-bigdata`.

Installer et démarrer le cluster pour la première fois : `docs/guide-relance.md` (6 minutes mesurées).

## 1. Vue d'ensemble

| Tâche | Fréquence | Section |
|---|---|---|
| Démarrer ou arrêter le cluster | à la demande | 2 |
| Traiter une nouvelle livraison (J2, J3...) | à chaque livraison | 3 |
| Faire tourner le flux des capteurs | en continu | 4 |
| Vérifier la santé de la plateforme | chaque jour | 5 |
| Réagir à un incident | au besoin | 6 |

## 2. Démarrer et arrêter

| Action | Commande |
|---|---|
| Démarrer (ou redémarrer après une mise à jour du code) | `docker compose up -d --build` |
| État des 9 conteneurs | `docker compose ps` |
| Mettre en pause, données conservées | `docker compose stop`, puis `docker compose start` |
| Supprimer les conteneurs, données HDFS conservées | `docker compose down` |
| **Tout effacer**, HDFS compris | `docker compose down -v` (irréversible : réingérer toutes les livraisons ensuite) |

Après chaque démarrage, attendre 45 secondes, puis vérifier : `docker exec spark-client spark-submit tools/verif_cluster.py` doit afficher `Cluster OK`.

## 3. Traiter une nouvelle livraison

Exemple avec J2. Chaque étape doit réussir avant de passer à la suivante.

**Étape 0, la première fois seulement :** créer l'arborescence, les droits et les quotas.

```powershell
docker exec namenode bash /opt/project/tools/init_hdfs.sh
```

**Étape 1 : vérifier la date logique de la livraison** dans `conf/app.json`, section `dates_livraison`. J2 et J3 y sont renseignées par hypothèse (2026-03-01 et 2026-04-01) : à corriger si la livraison réelle indique une autre date d'extraction.

**Étape 2 : copier la livraison dans `data/`** du projet, par exemple `data/J2/commandes/...`, puis la déposer dans HDFS :

```powershell
docker exec namenode bash /opt/project/tools/deposer_livraison.sh J2 /opt/project/data
```

Contrôle : 4 lignes `commandes`, `produits`, `clients`, `logs_web`, chacune avec son nombre de fichiers.

**Étape 3 : Bronze**

```powershell
docker exec spark-client spark-submit src/bronze.py J2
```

Contrôle : 4 lignes `[bronze] ... | OK` et `Ingestion Bronze de J2 terminée sans perte.` Sinon, voir 6.4.

**Étape 4 : exploration des anomalies** (recommandé à chaque nouvelle livraison)

```powershell
docker exec spark-client spark-submit src/exploration.py J2
```

Comparer avec `docs/anomalies-j1.md` : une anomalie nouvelle (colonne ajoutée, nouveau format de date...) peut demander une nouvelle règle.

**Étape 5 : Silver**, dans cet ordre (les commandes vérifient les clients et produits reçus) :

```powershell
docker exec spark-client spark-submit src/silver_logs.py J2
docker exec spark-client spark-submit src/silver_commandes.py J2
docker exec spark-client spark-submit src/silver_produits.py J2
docker exec spark-client spark-submit src/silver_clients.py J2
```

Contrôle : pour chacun, `[silver] <source> : total=... | propres=... + rejets=... + doublons=... = ... | OK`.

**Étape 6 : Gold**

```powershell
docker exec spark-client spark-submit src/gold.py
```

Contrôle : `[gold] commandes sans version de produit à leur date : 0`. Une valeur non nulle signale un produit commandé avant sa première version connue.

**Rejouer une livraison** : relancer les mêmes étapes. Chaque couche remplace la partition de la livraison (Bronze, Silver) ou la table entière (dimensions, Gold) : aucun doublon.

## 4. Flux des capteurs

```powershell
# Traitement : tourne pendant la durée indiquée (en secondes)
docker exec spark-client spark-submit src/streaming_capteurs.py 3600

# Source du flux (dans une autre fenêtre), vitesse réelle : un fichier toutes les 5 s
docker exec spark-client python3 tools/stream_replay.py --src /opt/project/data/echantillon/J1/capteurs --hdfs-dest /datalake/landing/capteurs
```

| Situation | Action |
|---|---|
| Le traitement s'est arrêté (panne, redémarrage) | Le relancer : il reprend au lot suivant grâce à `/checkpoints/capteurs_*`, sans perte ni doublon |
| Reprendre le rejeu à un fichier donné | `stream_replay.py ... --start-at 200` |
| Suivre le traitement en cours | http://localhost:4040, onglet *Structured Streaming* |
| Changer la logique du traitement (fenêtre, colonnes) | Supprimer les checkpoints et sorties concernés, puis relancer (un checkpoint n'est valable que pour la requête qui l'a créé) |
| Tout remettre à zéro | `docker exec namenode bash -c "hdfs dfs -rm -r -f -skipTrash /datalake/landing/capteurs/* /checkpoints/capteurs* /datalake/gold/capteurs_* /datalake/rejects/capteurs"` |

Les agrégats d'une minute n'apparaissent que 5 minutes plus tard (watermark) : c'est normal. Les alertes sont écrites immédiatement.

## 5. Surveillance quotidienne

| Vérification | Commande ou adresse | Valeur attendue |
|---|---|---|
| DataNodes vivants | `docker exec namenode hdfs dfsadmin -report` | `Live datanodes (3)`, `Under replicated blocks: 0` |
| Santé des blocs | `docker exec namenode hdfs fsck /datalake` | `Status: HEALTHY`, `Missing blocks: 0` |
| Quotas | `docker exec namenode hdfs dfs -count -q -h -v /datalake/landing /datalake/bronze /datalake/silver /datalake/gold /datalake/rejects` | `REM_SPACE_QUOTA` loin de 0 |
| NodeManagers | `docker exec resourcemanager yarn node -list` | `Total Nodes:2`, `RUNNING` |
| Traitements | http://localhost:8088 | `SUCCEEDED`, aucun bloqué en `ACCEPTED` |
| Historique Spark | http://localhost:18080 | durées stables d'une exécution à l'autre |
| Qualité du code | onglet *Actions* de GitHub | coche verte (CI) |
| Volume des rejets | `docker exec namenode hdfs dfs -du -s -h /datalake/rejects/*` | stable d'une livraison à l'autre ; une hausse brutale signale un problème de source ou de règle |

## 6. Procédures d'incident

Pour chaque incident réel, rédiger une fiche sur le modèle de `docs/fiche-incident-datanode.md` : symptôme, hypothèses, preuves, cause, correction, validation, prévention.

### 6.1 Un DataNode est mort

Symptôme : `Dead datanodes (1)`, blocs sous-répliqués, avertissements `NoRouteToHostException` dans les traitements.

1. `docker compose ps` : le conteneur est-il arrêté (`Exited`) ?
2. `docker compose logs datanode3` : lire la dernière erreur.
3. `docker start datanode3`, attendre 1 minute.
4. Valider : `Live datanodes (3)` et `hdfs fsck /datalake` `HEALTHY` avec 0 bloc sous-répliqué.

Les données restent lisibles pendant la panne (2 copies sur 3). La détection prend 10 min 30 (mesurée : 10 min 41).

### 6.2 Un traitement Spark reste en `ACCEPTED`

Cause : plus de mémoire libre dans YARN (8 Go en tout). Voir http://localhost:8088 : un autre traitement, souvent un streaming oublié, occupe les ressources. L'arrêter :

```powershell
docker exec resourcemanager yarn application -list
docker exec resourcemanager yarn application -kill <application_id>
```

### 6.3 Un traitement échoue

Lire les journaux complets de l'application :

```powershell
docker exec resourcemanager yarn logs -applicationId <application_id> | Select-String "Error|Exception" | Select-Object -First 20
```

L'identifiant est affiché par `spark-submit` et sur http://localhost:8088.

### 6.4 Écart de comptage (`ECART` en Bronze ou en Silver)

Le programme s'arrête volontairement : l'égalité propres + rejets + doublons = total n'est pas respectée, ou des lignes manquent en Bronze. Ne pas passer à l'étape suivante.

1. Relancer l'étape : un écart dû à une écriture interrompue disparaît au rejeu.
2. S'il persiste : lancer `src/exploration.py` sur la livraison et chercher une structure nouvelle (colonne ajoutée, séparateur, encodage).

### 6.5 Quota dépassé

Symptôme : `The DiskSpace quota of /datalake/... is exceeded`. Vérifier l'occupation (section 5). Supprimer les jeux de test inutiles (`/datalake/bench`), ou relever le quota en recalculant le besoin (`docs/arborescence-hdfs.md`, section 3) :

```powershell
docker exec namenode hdfs dfsadmin -setSpaceQuota 20g /datalake/bronze
```

Attention : HDFS réserve 384 Mo (1 bloc × 3 copies) pour écrire même un petit fichier.

### 6.6 `Incompatible clusterIDs` au démarrage d'un DataNode

Le volume du NameNode a été effacé mais pas ceux des DataNodes. Seule solution : `docker compose down -v`, puis tout réingérer (section 3).

## 7. Points d'attention connus

| Point | Conséquence | Action |
|---|---|---|
| Dates logiques de J2 et J3 supposées | Mauvaise partition si la date réelle diffère | Vérifier `conf/app.json` à chaque livraison (section 3, étape 1) |
| Dédoublonnage des commandes à l'intérieur d'une livraison seulement | Une commande de J1 répétée dans J2 serait présente deux fois en Silver | Vérifier à la réception de J2 |
| Sel de pseudonymisation dans `conf/app.json` | Connu de quiconque lit le dépôt | En production, le stocker dans un coffre à secrets |
| Pas de Kerberos | Les droits HDFS protègent des erreurs, pas des utilisateurs malveillants | Activer Kerberos en production |
| 3 DataNodes pour une réplication de 3 | Après une panne, la 3e copie ne peut pas être recréée | Au moins 4 DataNodes en production |
