# Streaming des capteurs (Lot 5)

Programme : `src/streaming_capteurs.py` (Spark Structured Streaming, sur YARN).

## Chaîne

```
data/.../capteurs/*.jsonl
        │  tools/stream_replay.py : un fichier toutes les 5 s (dépôt atomique)
        ▼
HDFS /datalake/landing/capteurs/
        │  src/streaming_capteurs.py : micro-lots toutes les 10 s
        ├──► /datalake/gold/capteurs_agregats   moyenne, min, max par machine, mesure et minute
        ├──► /datalake/gold/capteurs_alertes    mesures au-delà du seuil
        └──► /datalake/rejects/capteurs         lignes JSON illisibles
        état de reprise : /checkpoints/capteurs_agregats, _alertes, capteurs
```

## Démonstration

Dans deux fenêtres PowerShell :

```powershell
# Fenêtre 1 : le traitement (s'arrête seul après 600 s)
docker exec spark-client spark-submit src/streaming_capteurs.py 600

# Fenêtre 2 : le flux, accéléré 10 fois (un fichier toutes les 0,5 s)
docker exec spark-client python3 tools/stream_replay.py --src /opt/project/data/echantillon/J1/capteurs --hdfs-dest /datalake/landing/capteurs --speed 10
```

Pour repartir de zéro (flux, résultats et état de reprise) :

```powershell
docker exec namenode bash -c "hdfs dfs -rm -r -f -skipTrash /datalake/landing/capteurs/* /checkpoints/capteurs* /datalake/gold/capteurs_* /datalake/rejects/capteurs"
```

## Données d'entrée (J1, 120 fichiers)

Mesuré hors ligne avant de choisir les paramètres :

| Mesure | Valeur |
|---|---|
| Événements lisibles | 10 756 |
| Lignes JSON illisibles (tronquées) | 27 |
| Événements reçus en double (même `event_id`) | 202 |
| Retard entre `event_time` (mesure) et l'heure d'arrivée du fichier | médiane 2,6 s ; 99e centile 174 s ; **maximum 299,6 s** |
| Valeurs vides ou envoyées en texte (`"58.14"`) | 52 vides, 24 en texte |
| Mesures au-delà du seuil | 20 températures, 20 vibrations, 20 pressions |

## Choix et justifications

| Élément | Choix | Justification |
|---|---|---|
| Source | Fichiers déposés dans HDFS | Kafka est hors périmètre ; `stream_replay.py` dépose chaque fichier sous un nom caché puis le renomme : Spark ne lit jamais un fichier à moitié copié |
| Schéma | Explicite, `value` lu en texte puis converti | En streaming, Spark ne peut pas deviner le schéma ; certaines valeurs arrivent entre guillemets |
| Fenêtre | 1 minute, sur `event_time` | Agrège selon l'heure de **mesure**, pas l'heure d'arrivée : un événement en retard est compté dans la bonne minute |
| Watermark | **5 minutes** | Le retard maximal mesuré est de 299,6 s : 5 minutes acceptent tous les événements en retard observés. Plus long, Spark garderait plus d'état en mémoire et publierait les fenêtres plus tard |
| Déduplication | `dropDuplicatesWithinWatermark(["event_id"])` | Un événement reçu deux fois n'est compté qu'une fois ; le watermark borne la mémoire nécessaire (Spark oublie les identifiants de plus de 5 minutes) |
| Alertes | Température > 85 °C, vibration > 12 mm/s, pression > 8 bar | Seuils de l'énoncé, appliqués après déduplication |
| Mode de sortie | `append` | Une fenêtre n'est écrite qu'une fois définitive (quand le watermark l'a dépassée) : jamais de mise à jour d'une ligne déjà écrite |
| Écriture | Fichiers Parquet + checkpoint | Le puits « fichiers » de Spark note dans `_spark_metadata` les lots déjà écrits, et le checkpoint note les fichiers d'entrée déjà lus : écriture idempotente (exactly-once) |
| Lignes illisibles | Écrites dans `rejects/capteurs` | Rien n'est perdu silencieusement |

## Preuves

Test réalisé le 6 décembre 2026, avec un arrêt brutal au milieu du flux :

| Étape | Action | Résultat |
|---|---|---|
| 1 | Démarrage du traitement, rejeu des 60 premiers fichiers | 13 micro-lots traités ; 21 alertes écrites ; 0 agrégat (aucune fenêtre encore close : le watermark n'a pas avancé de 5 minutes) |
| 2 | **Arrêt brutal** du traitement (`kill -9`) | |
| 3 | Redémarrage sur le même checkpoint, rejeu des 60 fichiers restants | Reprise au lot suivant |
| 4 | Lecture des résultats | voir ci-dessous |
| 5 | Troisième démarrage, **sans nouvelle donnée** | Résultats strictement identiques : rien n'est réécrit |

Résultats après la reprise, identiques après le troisième démarrage :

```
ALERTES    60 lignes, 60 event_id distincts : temperature 20, pression 20, vibration 20
ILLISIBLES 27
AGREGATS   720 lignes, 720 fenêtres distinctes (machine, mesure, minute), de 08:00 à 08:03
watermark final : 2026-01-31 08:04:59 (heure de Paris)
```

- **Reprise après arrêt** : les 60 alertes et les 27 lignes illisibles correspondent exactement aux valeurs mesurées hors ligne. Rien n'a été perdu pendant l'arrêt brutal, rien n'a été compté deux fois.
- **Idempotence** : chaque alerte et chaque fenêtre n'apparaissent qu'une fois, même après trois démarrages.
- **Watermark** : le dernier événement date de 08:09:59, donc le watermark est à 08:04:59. Les fenêtres jusqu'à 08:04 sont closes et écrites ; celle de 08:04 à 08:05 et les suivantes attendent d'éventuels retardataires, comme prévu. Elles seraient écrites à l'arrivée de données plus récentes.

## Limites

- Les fenêtres des 5 dernières minutes d'un flux qui s'arrête ne sont jamais écrites en mode `append` : c'est le prix de la garantie « une fenêtre écrite est définitive ».
- Un événement arrivé plus de 5 minutes en retard serait ignoré. Aucun dans J1 ; à surveiller sur les livraisons suivantes.
