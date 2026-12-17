# SmartTraffic

Application Streamlit pour analyser les volumes horaires de l’I-94, prévoir le trafic à H+1 et estimer le risque de congestion. Les pages 1 à 3 utilisent les données et résultats fournis.

## Démarrage sous Windows

Ouvrir dans VS Code le dossier qui contient app.py. Dans PowerShell, créer un environnement si le dossier .venv est absent.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe src/verifier_sqlite.py --init
.\.venv\Scripts\python.exe -m streamlit run app.py
```

Le test SQLite crée une sauvegarde de la base existante avant initialisation. Aucune donnée de test ne sera insérée dans cette base. Le modèle de P2 requiert Java 17 ou 21. Sous Windows, la fonction create_spark_session du projet vérifie la présence de winutils.exe et hadoop.dll dans le sous-dossier bin de HADOOP_HOME ou dans C:\hadoop\bin.

## Architecture et responsabilités

| Emplacement | Rôle |
|---|---|
| app.py, .streamlit et src/ui.py | Accueil, navigation et thème |
| pages/ | Interfaces d’analyse, de prévision et de détection du risque |
| notebooks/ | Expériences exécutées 01, 02 et 03 |
| src/preprocessing.py | Données Metro Interstate Traffic Volume vers Parquet et CSV horaires |
| src/feature_engineering.py et src/prediction.py | Variables historiques et prédiction Random Forest |
| src/congestion.py | Attribution des quatre niveaux selon les seuils de models/thresholds.json |
| database/init.sql et src/database.py | Création des tables et accès SQLite |
| models/ | Pipeline de P2, seuils, modèle K-Means et normalisation Spark. Le dossier kmeans_model conserve les anciens fichiers de P3 pour référence. |
| results/ | Prédictions, erreurs, niveaux de risque et métriques |
| rapport/ et reports/figures/ | Textes du rapport et figures |

## Reproduire P3

Le notebook 03 utilise le Parquet de P1 et predictions.csv de P2. Les résultats sont déjà inclus. Une réexécution remplace les sorties de P3. Utiliser les répertoires kmeans_spark et scaler_spark pour la nouvelle analyse. Les quantiles définissent les alertes. Les deux groupes de K-Means servent à la comparaison exploratoire. Le volume seul ne confirme pas un embouteillage.

## Intégration dans une copie existante

Fermer Streamlit. Sauvegarder les changements locaux avant de fusionner les fichiers du dossier SmartTraffic avec le dossier contenant app.py. Conserver .git, .venv et database/traffic.db sur le PC. Le fichier FICHIERS.md liste les différences avec le ZIP initial. Les 2 204 CSV préparés par P1 sont conservés. Les tables live_traffic et live_alerts restent disponibles pour la suite du projet.
