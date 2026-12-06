#!/usr/bin/env python3
"""Étape « reduce » de Hadoop Streaming : somme des montants par pays.

Hadoop trie les sorties du map par clé avant de les envoyer ici : toutes les
lignes d'un même pays arrivent à la suite. On additionne tant que le pays ne
change pas, puis on écrit le total.
"""
import sys

pays_courant, total = None, 0.0
for ligne in sys.stdin:
    pays, montant = ligne.rstrip("\n").split("\t")
    if pays != pays_courant:
        if pays_courant is not None:
            print(f"{pays_courant}\t{total:.2f}")
        pays_courant, total = pays, 0.0
    total += float(montant)
if pays_courant is not None:
    print(f"{pays_courant}\t{total:.2f}")