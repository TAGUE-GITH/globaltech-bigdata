# Dictionnaire de données

Toutes les tables sont au format Parquet (compression Snappy) dans HDFS, sous `/datalake`. Les volumes indiqués sont ceux de l'échantillon J1.

Conventions :

- Les colonnes qui commencent par `_` sont techniques (traçabilité), pas métier.
- `date_ingestion` : date logique de la livraison (J1 = 2026-02-01), clé de partition et de rejeu.
- Montants en euros, en `decimal` (exacts au centime).
- Heures : fuseau Europe/Paris.

## 1. Fichiers bruts reçus (landing)

D'après le dictionnaire du kit étudiant.

**Commandes** (CSV, séparateur virgule, UTF-8, en-tête répété dans chaque fichier)

| Colonne | Description |
|---|---|
| `order_id` | Identifiant de commande |
| `order_ts` | Date et heure de commande, ISO 8601 sans fuseau, heure de Paris |
| `customer_id` | Identifiant client |
| `product_id` | Identifiant produit |
| `quantity` | Quantité commandée |
| `unit_price_eur` | Prix unitaire facturé (EUR), après remise éventuelle |
| `country` | Pays de livraison, code ISO 3166-1 alpha-2 |
| `warehouse_id` | Entrepôt expéditeur |
| `channel` | `web`, `edi`, `commercial`, `partenaire` |
| `status` | `COMPLETED`, `SHIPPED`, `CANCELLED`, `RETURNED` |

**Produits** (CSV, une ligne par version) : `product_id`, `product_name`, `family`, `category`, `unit_price_eur` (prix catalogue), `updated_at` (début de validité), `extracted_at` (date d'extraction).

**Clients** (CSV, données personnelles) : `customer_id`, `company_name`, `contact_first_name`, `contact_last_name`, `email`, `phone`, `country`, `city`, `segment`, `created_at`, `updated_at`.

**Logs web** : format Apache combined suivi du temps de réponse en millisecondes.

**Capteurs** (JSON Lines) : `event_id`, `sensor_id`, `machine_id`, `site`, `country`, `metric` (`temperature`, `vibration`, `pression`), `value`, `unit`, `event_time` (avec fuseau). Le nom du fichier donne l'heure d'arrivée.

## 2. Bronze : `/datalake/bronze/<source>`

Copie sans perte des fichiers reçus. Partitionné par `date_ingestion`.

| Table | Lignes (J1) | Colonnes |
|---|---|---|
| `commandes`, `produits`, `clients` | 101 200 / 592 / 5 127 | Toutes les colonnes du fichier source, **en texte**, plus `_ligne_invalide` |
| `logs_web` | 50 000 | `ligne` : la ligne de log brute |

Colonnes techniques communes :

| Colonne | Type | Description |
|---|---|---|
| `_ligne_invalide` | texte | Ligne CSV entière quand elle n'a pas le bon nombre de champs, sinon vide |
| `_livraison` | texte | Livraison d'origine (J1, J2, J3) |
| `_fichier_source` | texte | Chemin HDFS du fichier d'origine |
| `_ingere_le` | horodatage | Date et heure de l'ingestion |
| `date_ingestion` | date | Partition : date logique de la livraison |

## 3. Silver : `/datalake/silver/<source>`

### `silver/commandes` (98 434 lignes, une par commande, partitionné par `date_ingestion`)

| Colonne | Type | Description |
|---|---|---|
| `order_id` | texte | Identifiant, unique |
| `order_ts` | horodatage | Date et heure de commande (4 formats d'origine acceptés) |
| `date_commande` | date | Jour de la commande |
| `customer_id` | texte | Client, existant dans les clients reçus |
| `product_id` | texte | Produit, existant dans les produits reçus |
| `quantity` | entier | Quantité, > 0 |
| `unit_price_eur` | decimal(12,2) | Prix unitaire facturé, > 0 |
| `country` | texte | Code ISO à 2 lettres (noms et codes à 3 lettres convertis) |
| `pays_deduit` | booléen | Vrai si le pays manquait et a été déduit de l'entrepôt |
| `warehouse_id` | texte | Entrepôt expéditeur |
| `channel` | texte | Canal de vente |
| `status` | texte | Statut, le plus avancé si la commande apparaissait plusieurs fois |
| `separateur_corrige` | booléen | Vrai si la ligne était séparée par des `;` et a été relue |
| `_livraison`, `_fichier_source`, `date_ingestion` | | Traçabilité |

### `silver/produits` (581 versions de 500 produits, table entière recalculée à chaque livraison)

| Colonne | Type | Description |
|---|---|---|
| `product_id` | texte | Produit |
| `version` | entier | Numéro de version (1, 2, ...) |
| `product_name` | texte | Libellé |
| `family`, `category` | texte | Famille et catégorie, casse normalisée (`Automatisme`) |
| `prix_catalogue_eur` | decimal(12,2) | Prix catalogue de cette version |
| `date_debut` | date | Début de validité |
| `date_fin` | date | Fin de validité (exclue) ; vide pour la version courante |
| `est_courante` | booléen | Vrai pour la dernière version du produit |
| `extrait_le` | horodatage | Date d'extraction du système source |
| `_livraison`, `date_ingestion` | | Traçabilité |

### `silver/clients` (5 000 lignes, une par client, table entière recalculée à chaque livraison)

| Colonne | Type | Description |
|---|---|---|
| `customer_id` | texte | Identifiant, unique |
| `company_name` | texte | Raison sociale (entreprise, pas une personne : conservée) |
| `contact_first_name_pseudo`, `contact_last_name_pseudo`, `email_pseudo`, `phone_pseudo` | texte | Empreintes SHA-256 salées des données personnelles |
| `email_valide` | booléen | Format de l'e-mail d'origine correct |
| `country` | texte | Code ISO à 2 lettres, ou `INCONNU` |
| `city` | texte | Ville |
| `segment` | texte | Segment client, ou `Inconnu` |
| `date_creation` | date | Création du client (2 formats d'origine acceptés) |
| `mis_a_jour_le` | horodatage | Dernière mise à jour |
| `_livraison`, `date_ingestion` | | Traçabilité |

### `silver/logs_web` (49 809 lignes, partitionné par `date_ingestion`)

| Colonne | Type | Description |
|---|---|---|
| `ip_pseudo` | texte | Empreinte SHA-256 salée de l'adresse IP |
| `horodatage` | horodatage | Date et heure de la requête |
| `jour` | date | Jour de la requête |
| `methode`, `url`, `protocole` | texte | Requête HTTP |
| `statut` | entier | Code de réponse HTTP (200, 404, 500...) |
| `taille_octets` | entier long | Taille de la réponse |
| `referer` | texte | Page d'origine, vide si absente |
| `user_agent` | texte | Navigateur ou robot |
| `temps_reponse_ms` | entier | Temps de réponse en millisecondes |
| `_livraison`, `_fichier_source`, `date_ingestion` | | Traçabilité |

## 4. Rejets : `/datalake/rejects/<source>`

Même format pour toutes les sources, partitionné par `date_ingestion`.

| Colonne | Type | Description |
|---|---|---|
| `motif_rejet` | texte | Règle enfreinte (ex. `quantite_negative`, `client_inconnu`, `format_invalide`) |
| `contenu` | texte | Ligne rejetée, en JSON |
| `_livraison`, `_fichier_source` | texte | Origine |
| `_rejete_le` | horodatage | Date et heure du rejet |
| `date_ingestion` | date | Partition |

Exception : `rejects/capteurs` (streaming) contient `_ligne_invalide`, `event_id` et `_rejete_le`.

Liste des motifs par source : `docs/couche-silver.md`.

## 5. Gold : `/datalake/gold/<table>`

Lisible par les analystes (droits 755). Aucune donnée personnelle.

### Modèle en étoile

| Table | Grain | Colonnes |
|---|---|---|
| `fait_commandes` | une commande | `order_id`, `date_commande`, `order_ts`, `customer_id`, `product_id`, `version_produit`, `family`, `quantity`, `unit_price_eur`, `prix_catalogue_eur` (prix en vigueur à la date de commande), `country`, `channel`, `status`, `warehouse_id`, `montant_eur` (quantité × prix facturé), `ca_eur` (montant, 0 si annulée) |
| `dim_produit` | une version de produit | colonnes de `silver/produits` |
| `dim_client` | un client | `customer_id`, `company_name`, `country`, `city`, `segment`, `date_creation` |
| `dim_date` | un jour | `date`, `annee`, `mois`, `annee_mois`, `jour_semaine` (1 = dimanche), `semaine`, `est_weekend` |
| `dim_pays` | un pays | `country`, `entrepots` (liste) |

Jointures : `fait_commandes.customer_id` → `dim_client` ; (`product_id`, `version_produit`) → `dim_produit` ; `date_commande` → `dim_date.date` ; `country` → `dim_pays`.

### Indicateurs

| Table | Colonnes | Définition |
|---|---|---|
| `ind_ca_pays_mois` | `country`, `annee_mois`, `ca_eur`, `nb_commandes` | CA hors annulations par pays et par mois |
| `ind_top_produits_pays` | `country`, `product_id`, `ca_eur`, `rang` | 5 premiers produits par CA dans chaque pays |
| `ind_ca_moyenne_mobile` | `date_commande`, `ca_jour_eur`, `ca_moyenne_mobile_7j` | CA quotidien et moyenne du jour et des 6 jours précédents |
| `ind_remise_famille` | `family`, `nb_lignes`, `remise_moyenne_pct`, `lignes_prix_mis_a_jour` | Remise = 1 − prix facturé / prix catalogue en vigueur à la date de commande |
| `ind_taux_annulation` | `channel`, `nb_commandes`, `taux_annulation_pct`, `taux_retour_pct` | Part des commandes annulées et retournées par canal |
| `ind_panier_segment` | `segment`, `nb_clients`, `panier_moyen_eur`, `ca_eur` | CA moyen par commande selon le segment du client |
| `ind_erreurs_web` | `jour`, `nb_requetes`, `nb_404`, `nb_5xx`, `taux_404_pct`, `taux_5xx_pct` | Taux d'erreurs du site par jour |
| `ind_incidents_web` | `heure`, `nb_requetes`, `nb_5xx`, `taux_5xx_pct`, `seuil_pct`, `incident` | Heure en incident si taux 5xx > moyenne + 4 écarts-types |

### Streaming des capteurs

| Table | Colonnes | Définition |
|---|---|---|
| `capteurs_agregats` | `debut_fenetre`, `fin_fenetre`, `site`, `machine_id`, `metric`, `unit`, `nb_mesures`, `moyenne`, `minimum`, `maximum` | Statistiques par machine, mesure et minute, après déduplication |
| `capteurs_alertes` | `event_id`, `event_time`, `site`, `machine_id`, `sensor_id`, `metric`, `value`, `unit`, `seuil` | Mesures au-delà du seuil : température > 85 °C, vibration > 12 mm/s, pression > 8 bar |

## 6. Règles métier

| Règle | Valeur | Appliquée dans |
|---|---|---|
| Fuseau horaire de référence | Europe/Paris | `src/commun.py` |
| Chiffre d'affaires | quantité × prix unitaire facturé, hors commandes annulées | `src/gold.py` |
| Prix catalogue applicable | version du produit en vigueur à la date de commande (SCD 2) | `src/gold.py` |
| Seuils d'alerte capteurs | 85 °C, 12 mm/s, 8 bar | `src/streaming_capteurs.py` |
