# Réplication 3 contre erasure coding

## Principe

| | Réplication 3 | Erasure coding XOR-2-1 |
|---|---|---|
| Comment | Chaque bloc est copié en entier sur 3 DataNodes | Les données sont découpées en 2 morceaux, et un 3e morceau de **parité** est calculé (XOR des deux autres). Les 3 morceaux vont sur 3 DataNodes |
| Reconstruction | On lit une autre copie | On recalcule le morceau perdu à partir des deux autres |
| Surcoût théorique | 3 / 1 = **×3** | (2 + 1) / 2 = **×1,5** |
| Pannes supportées | **2** DataNodes | **1** DataNode |

XOR-2-1 est la seule politique d'erasure coding utilisable sur notre cluster : une politique à *k* morceaux de données et *m* de parité exige au moins *k + m* DataNodes. RS-3-2 en demande 5 et RS-6-3 en demande 9 ; nous en avons 3.

## Expérience

Script : `tools/test_erasure_coding.sh`. Un même fichier de 18 574 867 octets (logs web et commandes de J1) est écrit dans deux dossiers HDFS : l'un en réplication 3 (par défaut), l'autre avec la politique `XOR-2-1-1024k`.

```powershell
docker exec namenode bash /opt/project/tools/test_erasure_coding.sh preparer
docker exec namenode bash /opt/project/tools/test_erasure_coding.sh lire
docker stop datanode3
docker exec namenode bash /opt/project/tools/test_erasure_coding.sh lire
docker stop datanode2
docker exec namenode bash /opt/project/tools/test_erasure_coding.sh lire
docker start datanode2 datanode3
```

La lecture vérifie l'empreinte MD5 du fichier relu : une lecture n'est « OK » que si le contenu est identique à l'original.

### 1. Volume physique

```
Taille logique | espace physique | dossier
18574867         55724601          /tmp/test-ec/replication
18574867         28012051          /tmp/test-ec/xor
```

| | Taille logique | Espace physique | Facteur mesuré |
|---|---|---|---|
| Réplication 3 | 18,6 Mo | 55,7 Mo | **×3,00** |
| XOR-2-1 | 18,6 Mo | 28,0 Mo | **×1,51** |

L'erasure coding occupe **49,7 % d'espace physique en moins**. Le léger écart avec ×1,5 vient du dernier morceau, incomplet, qui reçoit quand même une cellule de parité entière (cellules de 1 Mo).

### 2. Tolérance aux pannes

| Situation | Réplication 3 | XOR-2-1 |
|---|---|---|
| 3 DataNodes actifs | OK, 1,7 s | OK, 1,6 s |
| 1 DataNode arrêté | OK, 1,7 s | OK, **61,7 s** |
| 2 DataNodes arrêtés | **OK**, 1,6 s | **ÉCHEC DE LECTURE** |
| Après redémarrage | OK, 1,6 s | OK, 1,6 s |

**Lecture de ces résultats :**

- Avec **2 pannes**, la réplication garde une copie complète et lisible. L'erasure coding n'a plus qu'un morceau sur trois : les données sont **inaccessibles** tant qu'un DataNode n'est pas revenu.
- Avec **1 panne**, l'erasure coding fonctionne, mais la lecture passe de 1,6 s à 61,7 s. Le client attend d'abord l'expiration de la connexion vers le DataNode arrêté (environ 60 s), puis recalcule le morceau manquant à partir de la parité. Ce calcul utilise ici le codec Java, plus lent que la bibliothèque native ISA-L, absente de l'image (avertissement `Loading ISA-L failed`).
- HDFS signale aussi que XOR-2-1 voudrait **3 racks** (baies de serveurs) : notre cluster n'en a qu'un, donc une panne de rack entière ferait tout perdre.

## Coût (FinOps)

Pour un volume utile de 1 To, avec une **hypothèse** de 20 € par To de disque et par mois (ordre de grandeur, à remplacer par le tarif réel) :

| Stratégie | Espace physique | Coût mensuel | Pannes supportées | DataNodes minimum |
|---|---|---|---|---|
| Réplication 3 | 3 To | 60 € | 2 | 3 |
| XOR-2-1 | 1,5 To | 30 € | 1 | 3 |
| RS-3-2 | 1,67 To | 33 € | 2 | 5 |
| RS-6-3 | 1,5 To | 30 € | 3 | 9 |

RS-6-3 offre le meilleur compromis (moitié moins d'espace que la réplication et une panne de plus supportée), mais demande un cluster d'au moins 9 DataNodes. Les facteurs de RS-3-2 et RS-6-3 sont théoriques (non mesurables sur 3 DataNodes) ; celui de XOR-2-1 est mesuré.

## Décision pour le projet

| Données | Choix | Justification |
|---|---|---|
| Bronze, Silver, Gold | **Réplication 3** | Avec 3 DataNodes, c'est la seule option qui supporte 2 pannes. Ces données sont lues souvent : la réplication garde des lectures rapides même pendant une panne (1,7 s contre 61,7 s). Nos fichiers Parquet font environ 1 Mo : l'erasure coding n'apporte presque rien sur des fichiers aussi petits |
| Archives froides (anciennes livraisons de `landing`, une fois ingérées) | Erasure coding, **sur un cluster d'au moins 9 DataNodes (RS-6-3)** | Gros fichiers rarement relus : la lenteur de reconstruction importe peu, l'économie d'espace (50 %) compte |

Sur notre cluster de 3 DataNodes, l'erasure coding diviserait le coût de stockage par deux, mais au prix de la perte d'accès aux données dès la deuxième panne : nous gardons la réplication 3.
