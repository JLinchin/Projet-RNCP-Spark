# Jeu de données PaySim (optionnel)

Par défaut, le producteur génère un flux synthétique au format PaySim (simulateur reproductible,
`producer/transaction_generator.py`).

Pour utiliser le vrai jeu de données :

1. Télécharger *PaySim1* sur Kaggle : https://www.kaggle.com/datasets/ealaxi/paysim1 (compte Kaggle requis)
2. Décompresser et renommer le fichier CSV en `paysim.csv` dans ce dossier
3. Relancer `./run.sh` : le producteur détecte le fichier et publie ses `n_transactions` premières lignes
   (paramètre de `config/config.ini`), horodatées à partir de la colonne `step` (1 step = 1 heure).

Le fichier complet (6,3 millions de lignes, ~470 Mo) ne doit pas être versionné dans Git.
