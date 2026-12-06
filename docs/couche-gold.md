\# Couche Gold



Lancement : `docker exec spark-client spark-submit src/gold.py`

Tables écrites dans /datalake/gold, lisible par les analystes (droits 755).



\## Modèle en étoile



| Table | Grain | Contenu |

|---|---|---|

| fait\_commandes | une ligne par commande | quantité, prix facturé, prix catalogue applicable, version du produit, montant, CA |

| dim\_produit | une ligne par version de produit | historique SCD type 2 (date\_debut, date\_fin, est\_courante) |

| dim\_client | une ligne par client | entreprise, pays, ville, segment (sans données personnelles) |

| dim\_date | une ligne par jour | année, mois, semaine, jour de la semaine, week-end |

| dim\_pays | une ligne par pays | entrepôts du pays |



Prix catalogue applicable : jointure de chaque commande avec la version du produit telle que

date\_debut <= date\_commande < date\_fin. Résultat sur J1 : 0 commande sans version.



Chiffre d'affaires : quantité × prix unitaire facturé, hors commandes annulées (règle de l'énoncé).



\## Indicateurs



| Table | Indicateur | Technique |

|---|---|---|

| ind\_ca\_pays\_mois | CA et nombre de commandes par pays et par mois | agrégation |

| ind\_top\_produits\_pays | Top 5 des produits par pays | fenêtre rank() par pays |

| ind\_ca\_moyenne\_mobile | CA quotidien et moyenne mobile 7 jours | fenêtre rowsBetween(-6, 0) |

| ind\_remise\_famille | Remise moyenne par famille : prix facturé contre prix catalogue à la date de commande | jointure SCD 2 |

| ind\_taux\_annulation | Taux d'annulation et de retour par canal | agrégation |

| ind\_panier\_segment | Panier moyen par segment de client | jointure avec dim\_client |

| ind\_erreurs\_web | Taux d'erreurs 404 et 5xx par jour | logs web Silver |

| ind\_incidents\_web | Heures en incident : taux 5xx > moyenne + 4 écarts-types | statistiques horaires |



\## Résultats sur J1



\- 98 434 commandes, CA total hors annulations : 111 007 357,72 EUR

\- Top 1 en France : P00042, 3 520 763,25 EUR (produit du déséquilibre de clé)

\- Incident web détecté : 7 janvier 2026 à 13 h, 10 erreurs 5xx sur 46 requêtes (21,7 %),

&#x20; pour un seuil de 6,8 %. Invisible dans le taux quotidien (1,7 % ce jour-là).

\- Remise moyenne par famille : de 1,1 % à 1,2 %.



\## Anomalie corrigée en Silver à cette occasion



Familles de produits écrites avec des casses différentes (Automatisme, AUTOMATISME,

automatisme) : normalisées dans src/silver\_produits.py (première lettre en majuscule).

