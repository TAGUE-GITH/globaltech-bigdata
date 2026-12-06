\# MapReduce contre Spark (Lot 6)



\## Le calcul comparé



Chiffre d'affaires par pays, avec des compteurs de lignes invalides, calculé deux fois avec \*\*exactement les mêmes règles\*\* :



| Règle | Compteur |

|---|---|

| Ligne sans 10 champs | `structure\_invalide` |

| Quantité ou prix illisible | `valeur\_illisible` |

| Quantité ou prix ≤ 0 | `valeur\_hors\_regle` |

| Pays pas sur 2 lettres, ou statut inconnu | `code\_invalide` |

| Commande annulée (hors CA, règle de l'énoncé) | `commande\_annulee` |

| Ligne retenue : CA += quantité × prix | `ligne\_valide` |



Données : le jeu agrandi `/datalake/bench/commandes\_csv` (échantillon J1 recopié 20 fois, 60 fichiers CSV, 2 024 060 lignes, 175 Mo), préparé par `tools/preparer\_bench.sh`.



| Version | Fichiers | Lancement |

|---|---|---|

| MapReduce (Hadoop Streaming) | `tools/mapreduce/mapper\_ca.py`, `reducer\_ca.py`, `lancer\_mapreduce.sh` | `docker exec namenode bash /opt/project/tools/mapreduce/lancer\_mapreduce.sh` |

| Spark | `src/ca\_pays\_spark.py` | `docker exec spark-client spark-submit src/ca\_pays\_spark.py` |



\## Résultats



Les deux versions donnent \*\*exactement les mêmes résultats\*\*, au centime près :



| Compteur | MapReduce | Spark |

|---|---|---|

| Lignes lues (en-têtes compris) | 2 024 060 (`Map input records`) | 2 024 060 |

| ligne\_valide | 1 901 960 | 1 901 960 |

| commande\_annulee | 101 620 | 101 620 |

| valeur\_hors\_regle | 7 240 | 7 240 |

| valeur\_illisible | 6 120 | 6 120 |

| code\_invalide | 5 940 | 5 940 |

| structure\_invalide | 1 120 | 1 120 |

| CA France | 658 823 060,00 € | 658 823 060,00 € |

| CA Allemagne | 375 032 104,80 € | 375 032 104,80 € |



\## Comparaison



| Critère | MapReduce | Spark |

|---|---|---|

| \*\*Durée totale\*\* (lancement compris) | \*\*100 s\*\* | \*\*27 s\*\* (3,7 fois plus rapide) |

| dont calcul seul | non séparable | 10,8 s |

| Lignes lues | 2 024 060, une seule lecture | 2 024 060, une seule lecture (mise en cache réutilisée par les deux agrégations) |

| Lignes de code utiles | 59, dans 3 fichiers (map 29, reduce 11, lancement 19) | 41 dans 1 fichier, dont une quinzaine pour le calcul ; le reste mesure et affiche |

| Compteurs de qualité | Mécanisme dédié : écrire `reporter:counter:...` sur la sortie d'erreur | Un simple `groupBy` sur une colonne « catégorie » |

| Agrégation | À écrire à la main : le reduce reçoit les lignes triées et doit détecter le changement de pays | `groupBy("pays").agg(sum(...))` |

| Résultats intermédiaires | Écrits sur disque entre map et reduce | Gardés en mémoire quand c'est possible |



\## Analyse du compromis



\*\*Pourquoi MapReduce est plus lent :\*\*



\- Chaque tâche map et reduce est un conteneur YARN qui démarre une JVM, puis un interpréteur Python : sur 60 petits fichiers, ce coût fixe se répète des dizaines de fois.

\- Les sorties du map sont écrites sur disque, triées, puis relues par le reduce.

\- Hadoop Streaming fait passer chaque ligne par l'entrée et la sortie standard entre Java et Python, sous forme de texte.



Spark démarre ses exécuteurs une seule fois, garde les données en mémoire entre les étapes, et le calcul est fait par le moteur Java : aucune ligne ne passe par Python.



\*\*Ce que MapReduce a pour lui :\*\* le modèle est simple à expliquer (une fonction qui transforme une ligne, une fonction qui agrège une clé), il ne dépend que de Hadoop, et chaque étape écrivant sur disque, une tâche en échec est simplement relancée.



\*\*Limite de la mesure :\*\* 175 Mo, c'est peu. Sur un volume bien plus grand, la part du coût fixe de démarrage baisse et l'écart se réduirait, mais l'écriture sur disque entre map et reduce resterait un désavantage de MapReduce.



\*\*Conclusion :\*\* à résultat identique, Spark est 3,7 fois plus rapide ici et demande moins de code, qui se lit comme la règle métier. MapReduce ne garde un intérêt que dans un environnement Hadoop sans Spark.

