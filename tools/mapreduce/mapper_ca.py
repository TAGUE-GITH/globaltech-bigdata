#!/usr/bin/env python3
"""Étape « map » de Hadoop Streaming : chiffre d'affaires par pays.

Hadoop envoie les lignes des fichiers CSV sur l'entrée standard. Pour chaque ligne
valide, on écrit « pays <tabulation> montant » sur la sortie standard.
Les lignes écartées sont comptées avec des compteurs Hadoop, écrits sur la sortie
d'erreur au format « reporter:counter:groupe,compteur,1 ».

Mêmes règles que src/ca_pays_spark.py, pour comparer des résultats identiques.
"""
import sys

STATUTS = {"COMPLETED", "SHIPPED", "CANCELLED", "RETURNED"}


def compter(nom):
    sys.stderr.write(f"reporter:counter:Qualite,{nom},1\n")


for ligne in sys.stdin:
    champs = ligne.rstrip("\n").split(",")
    if champs[0] == "order_id":                  # en-tête répété dans chaque fichier
        continue
    if len(champs) != 10:
        compter("structure_invalide")
        continue
    _, _, _, _, quantite, prix, pays, _, _, statut = champs
    try:
        quantite, prix = int(quantite), float(prix)
    except ValueError:
        compter("valeur_illisible")
        continue
    if quantite <= 0 or prix <= 0:
        compter("valeur_hors_regle")
        continue
    pays, statut = pays.strip().upper(), statut.strip().upper()
    if len(pays) != 2 or not pays.isalpha() or statut not in STATUTS:
        compter("code_invalide")
        continue
    if statut == "CANCELLED":                    # CA hors commandes annulées
        compter("commande_annulee")
        continue
    compter("ligne_valide")
    print(f"{pays}\t{quantite * prix:.2f}")