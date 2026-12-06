\# Silver des clients : doublons et pseudonymisation



Lancement : `docker exec spark-client spark-submit src/silver\_clients.py J1`



\## Résultat



Une ligne par client (customer\_id unique). Les données personnelles sont remplacées par

leur empreinte SHA-256 salée :



| Colonne Bronze | Colonne Silver |

|---|---|

| contact\_first\_name | contact\_first\_name\_pseudo |

| contact\_last\_name | contact\_last\_name\_pseudo |

| email | email\_pseudo (plus email\_valide : format correct ou non) |

| phone | phone\_pseudo |



company\_name est conservé : c'est le nom d'une entreprise, pas d'une personne.



\## Traitements



| Cas | Nombre (J1) | Traitement |

|---|---|---|

| customer\_id en double | 127 | Garder la version la plus récente, puis la plus complète |

| Pays manquant | 108 | Gardé avec INCONNU |

| Pays mal écrit (fr, France, Deutschland...) | 48 | Corrigé : ramené au code ISO à 2 lettres |

| Segment manquant | 52 | Gardé avec Inconnu |

| E-mail invalide | 29 | Gardé, signalé par email\_valide = false |

| Date de création au format 27/02/2021 | 25 | Corrigée (deux formats acceptés) |



Seul un client sans identifiant serait rejeté (motif identifiant\_manquant) : aucun dans J1.



\## Livraisons incrémentales



J1 est une extraction complète, J2 et J3 des deltas. Le programme relit toutes les

partitions Bronze jusqu'à la livraison traitée, garde la version la plus récente de chaque

client et remplace la table Silver. Le rejeu est donc sans doublon.



\## Résultat sur J1



&#x20;   \[silver] clients : total=5127 | propres=5000 + rejets=0 + doublons=127 = 5127 | OK

&#x20;   \[silver]   gardés avec valeur inconnue : pays=108, segment=52 ; e-mail invalide signalé=29

