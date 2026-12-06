# Couche Silver

## Rôle

Transformer les données brutes du Bronze en données **fiables** : chaque colonne a son vrai type, chaque ligne respecte les règles métier, les doublons sont retirés, les données personnelles sont pseudonymisées. Ce qui est écarté n'est jamais perdu : chaque ligne rejetée est rangée avec son motif.

## Modèle commun à toutes les sources

Les outils partagés sont dans `src/qualite.py`. Chaque source (logs, commandes, clients, produits) a son propre programme `src/silver_<source>.py`, qui suit les mêmes étapes :

| Étape | Fonction | Rôle |
|---|---|---|
| 1 | `lire_bronze` | Lire la partition Bronze de la livraison |
| 2 | *(propre à la source)* | Découper, typer, normaliser les colonnes |
| 3 | `separer` | Appliquer **toutes** les règles qualité **en un seul passage** |
| 4 | `dedupliquer` | Retirer les doublons parmi les lignes valides |
| 5 | `ecrire_partition`, `ecrire_rejets` | Écrire les lignes propres et les rejets |
| 6 | `bilan` | Vérifier **propres + rejets + doublons = total** |

### Les règles en un seul passage

Une règle est un couple `(motif, condition)`, où la condition est **vraie quand la ligne est invalide**. Exemple :

```python
("quantite_negative", F.col("quantity") < 0)
```

`separer` combine toutes les conditions dans une seule expression (`coalesce` de `when`) : la ligne reçoit le motif de la **première** règle qu'elle enfreint. Spark évalue cette expression en une seule lecture des données, quel que soit le nombre de règles. L'approche naïve (un filtre puis un comptage par règle) relirait les données autant de fois qu'il y a de règles.

L'ordre des règles compte : on met d'abord les défauts de structure (ligne vide, format invalide), puis les valeurs manquantes, puis les valeurs hors règles.

### Format commun des rejets

Tous les rejets vont dans `/datalake/rejects/<source>`, partitionnés par `date_ingestion`, avec les mêmes colonnes :

| Colonne | Contenu |
|---|---|
| `motif_rejet` | Le nom de la règle enfreinte |
| `contenu` | La ligne rejetée, en JSON, pour pouvoir l'examiner ou la corriger puis la rejouer |
| `_livraison`, `_fichier_source` | D'où vient la ligne |
| `_rejete_le` | Date et heure du rejet |

### Pseudonymisation

`pseudonymiser` remplace une donnée personnelle par son empreinte SHA-256, calculée avec un **sel** (une chaîne secrète ajoutée avant le calcul, dans `conf/app.json`) :

- La même valeur donne toujours la même empreinte : on peut encore compter les visiteurs distincts ou relier les commandes d'un même client.
- On ne peut pas retrouver la valeur d'origine à partir de l'empreinte.
- Sans le sel, quelqu'un pourrait calculer l'empreinte de toutes les adresses IP possibles et retrouver les vraies. Le sel l'en empêche.

Limite assumée : dans ce prototype, le sel est dans le dépôt Git. En production, il serait stocké dans un coffre à secrets, hors du code.

### Rejeu

Comme pour le Bronze, l'écriture `overwrite` en mode `dynamic` ne remplace que la partition de la livraison traitée : relancer le Silver de J1 ne crée aucun doublon.

## Logs web

```powershell
docker exec spark-client spark-submit src/silver_logs.py J1
```

### Transformation

Chaque ligne au format Apache combined est découpée en colonnes typées :

| Colonne | Type | Exemple |
|---|---|---|
| `ip_pseudo` | texte | empreinte SHA-256 de l'adresse IP |
| `horodatage` | horodatage | 2026-01-07 14:21:03 (heure de Paris) |
| `jour` | date | 2026-01-07 |
| `methode`, `url`, `protocole` | texte | GET, /catalogue/produit/P00042, HTTP/1.1 |
| `statut` | entier | 200, 404, 500 |
| `taille_octets` | entier long | 5123 |
| `referer` | texte, vide si `-` | https://www.google.com/ |
| `user_agent` | texte | Mozilla/5.0 ... |
| `temps_reponse_ms` | entier | 84 |

### Règles

| Ordre | Motif | Condition de rejet |
|---|---|---|
| 1 | `ligne_vide` | Ligne vide ou faite d'espaces |
| 2 | `format_invalide` | Ne respecte pas le format Apache combined (lignes coupées en deux) |
| 3 | `horodatage_illisible` | Date dans aucun format connu |

**Correction plutôt que rejet :** 58 lignes portent une date au format `2026-01-03 11:53:24` au lieu du format Apache. Elles sont lues avec un second format, à l'heure de Paris, au lieu d'être rejetées.

**Doublons :** une ligne de log identique au caractère près (même IP, même seconde, même URL, même temps de réponse) est considérée comme un doublon. Il n'y en a aucun dans J1.

**Adresse IP :** c'est une donnée personnelle au sens du RGPD ; elle est pseudonymisée. Les lignes rejetées gardent l'adresse en clair dans `contenu`, mais le dossier `rejects` n'est pas lisible par les analystes (droits `750`).

### Résultat sur J1

```
[silver] logs_web : total=50000 | propres=49809 + rejets=191 + doublons=0 = 50000 | OK
[silver]   rejet format_invalide               171
[silver]   rejet ligne_vide                     20
```

Relancé une seconde fois : mêmes nombres, 49 809 lignes au total dans le Silver, aucun doublon. Les jours couverts vont du 2026-01-01 au 2026-01-31.

## Commandes

```powershell
docker exec spark-client spark-submit src/silver_commandes.py J1
```

Programme : `src/silver_commandes.py`. Il applique les constats et les décisions de `docs/anomalies-j1.md`.

### Étapes

| Étape | Ce qui est fait |
|---|---|
| 1. Récupération | Les lignes écrites avec `;` au lieu de `,` sont relues : si on obtient exactement 10 champs, la ligne est sauvée (colonne `separateur_corrige`) |
| 2. Normalisation | Espaces retirés, valeurs vides mises à `null`, statut en majuscules, pays ramené au code ISO à 2 lettres (`France`, `FRA`, ` fr ` → `FR`) |
| 3. Typage | `order_ts` en horodatage (4 formats acceptés, heure de Paris), `quantity` en entier, `unit_price_eur` en décimal à 2 chiffres |
| 4. Déduction du pays | Pays manquant → pays de l'entrepôt (`WH-FR-01` → `FR`), décision 2 (colonne `pays_deduit`) |
| 5. Références | Le client et le produit existent-ils dans les livraisons Bronze reçues jusqu'ici ? |
| 6. Règles | 19 règles évaluées en un seul passage (`separer`) |
| 7. Doublons | Une seule ligne par `order_id`, celle du statut le plus avancé, décision 3 |

**Formats de date acceptés :** `2026-01-15T16:24:08`, `2026-01-15 16:24:08`, `15/01/2026 16:24:08` et les millisecondes depuis 1970 (`1768233374000`).

**Prix en décimal et non en nombre à virgule flottante :** un montant en euros doit être exact au centime. Un `double` peut donner 0,1 + 0,2 = 0,30000000000000004 ; le type `decimal(12,2)` garde exactement deux chiffres après la virgule.

**Vérification des références en broadcast :** les listes de clients (environ 5 000) et de produits (500) sont petites. Spark les copie sur chaque exécuteur au lieu de redistribuer les 100 000 commandes sur le réseau : c'est une jointure *broadcast*.

### Règles, dans l'ordre

| Motif | Rejetée si |
|---|---|
| `structure_invalide` | Mauvais nombre de champs, même après relecture avec `;` |
| `identifiant_manquant` | `order_id` vide |
| `date_manquante` | `order_ts` vide |
| `date_illisible` | `order_ts` dans aucun des 4 formats (`hier`, `N/A`, `2026-13-45T25:61:00`) |
| `date_future` | Date postérieure à la date de la livraison (année 2030). Décembre 2025 est gardé, décision 1 |
| `client_manquant`, `produit_manquant` | Identifiant vide |
| `quantite_manquante`, `quantite_invalide` | Quantité vide, ou non numérique (`2 pcs`, `NaN`, `abc`) |
| `quantite_nulle`, `quantite_negative` | Quantité = 0, ou < 0 |
| `prix_manquant`, `prix_invalide`, `prix_negatif_ou_nul` | Prix vide, non numérique, ou ≤ 0 |
| `pays_invalide` | Pas de code à 2 lettres, même après correspondance et déduction |
| `statut_invalide`, `canal_invalide` | Hors des valeurs du dictionnaire des données |
| `client_inconnu`, `produit_inconnu` | Absent des fichiers clients ou produits reçus |

### Doublons

Une fenêtre par `order_id` classe les lignes par statut, du plus avancé au moins avancé (`CANCELLED` > `RETURNED` > `COMPLETED` > `SHIPPED`), et garde la première. Cette seule opération traite à la fois les doublons exacts et les commandes enregistrées avec deux statuts. Exemple : `ORD0000027871`, présente avec `SHIPPED` et `RETURNED`, est gardée une fois, en `RETURNED`.

### Résultat sur J1

```
[silver] commandes : total=101200 | propres=98434 + rejets=1585 + doublons=1181 = 101200 | OK
[silver]   rejet client_manquant               330
[silver]   rejet produit_inconnu               268
[silver]   rejet quantite_negative             202
[silver]   rejet client_inconnu                198
[silver]   rejet prix_manquant                 195
[silver]   rejet quantite_nulle                100
[silver]   rejet quantite_invalide              80
[silver]   rejet prix_negatif_ou_nul            60
[silver]   rejet date_illisible                 47
[silver]   rejet structure_invalide             40
[silver]   rejet quantite_manquante             31
[silver]   rejet date_future                    18
[silver]   rejet date_manquante                 16
[silver]   corrigées : pays déduit de l'entrepôt=106, séparateur « ; »=15
```

Vérifications sur le résultat écrit :

- chaque `order_id` n'apparaît qu'une fois ;
- tous les pays sont des codes ISO valides (10 pays), tous les statuts sont dans la liste ;
- dates du 24/12/2025 au 31/01/2026, dont 484 commandes de décembre gardées ;
- relancé une seconde fois : mêmes nombres, une seule partition.

Les compteurs de corrections portent sur les lignes finales, après dédoublonnage : 16 lignes à `;` ont été relues, dont une était aussi un doublon.

### Limite connue

Le dédoublonnage se fait à l'intérieur d'une livraison. Si une commande de J1 réapparaît dans J2 (par exemple avec un nouveau statut), elle sera présente dans deux partitions. À traiter à la réception de J2 : soit en dédoublonnant sur toutes les partitions, soit en confirmant qu'une livraison ne contient que des commandes nouvelles.
