\# Silver des produits : historique en SCD type 2



Lancement : `docker exec spark-client spark-submit src/silver\_produits.py J1`



\## Principe



Une ligne = une version d'un produit, avec sa période de validité :



| Colonne | Rôle |

|---|---|

| product\_id, version | Le produit et le numéro de sa version (1, 2, 3...) |

| prix\_catalogue\_eur | Prix catalogue de cette version, en decimal(12,2) |

| date\_debut | Date à partir de laquelle la version s'applique (updated\_at) |

| date\_fin | Date de début de la version suivante (exclue) ; vide pour la version courante |

| est\_courante | Vrai pour la dernière version de chaque produit |



Prix applicable à une commande : la version telle que date\_debut <= date de commande < date\_fin

(ou date\_fin vide).



\## Livraisons incrémentales



J1 apporte tout l'historique, J2 et J3 seulement les nouvelles versions. Le programme relit

toutes les partitions Bronze jusqu'à la livraison traitée et recalcule l'historique complet,

puis remplace la table Silver. Le rejeu est donc sans doublon.



\## Règles



| Motif | Rejet si |

|---|---|

| structure\_invalide | mauvais nombre de champs |

| identifiant\_manquant | product\_id vide |

| prix\_invalide | prix non numérique, même après remplacement de la virgule |

| prix\_negatif\_ou\_nul | prix <= 0 |

| date\_debut\_illisible | updated\_at illisible |



Corrections : prix au format français ("205,16" -> 205.16). Doublons : même produit et même

date de début, on garde l'extraction la plus récente.



\## Résultat sur J1



&#x20;   \[silver] produits : total=592 | propres=581 + rejets=2 + doublons=9 = 592 | OK

&#x20;   \[silver]   produits par nombre de versions : 1 version(s)=419, 2 version(s)=81

&#x20;   \[silver]   versions courantes : 500 (une par produit : 500 produits)



Exemple : P00042, 49,22 € du 2025-10-01 au 2026-01-09, puis 43,62 € depuis le 2026-01-09.

