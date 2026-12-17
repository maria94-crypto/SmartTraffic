# SmartTraffic

SmartTraffic analyse le trafic de l’I-94 ouest, prévoit le volume de véhicules une heure à l’avance et signale les risques de congestion. L’application Streamlit rejoue les données historiques du jeu [Metro Interstate Traffic Volume](https://archive.ics.uci.edu/dataset/492/metro+interstate+traffic+volume). Une heure simulée défile toutes les cinq secondes.

**Pour une première démonstration**, suivre les étapes 1 à 5. Les données préparées et les modèles sont fournis. Les quatre notebooks servent à reproduire les expériences.

## 1. Vérifier les prérequis Windows

Configuration utilisée pour la démonstration sur Windows avec Git Bash et VS Code.

| Outil | Configuration |
|---|---|
| Git | Git Bash pour les commandes ci-dessous |
| Python | 3.11 avec le lanceur Windows `py` |
| Java | JDK 17 testé, JDK 21 également prévu par le projet |
| PySpark | 4.0.1 installé à l’étape 3 |
| Hadoop sous Windows | Composants natifs compatibles avec Hadoop 3.4.1 |

```bash
git --version
py -3.11 --version
java -version
where.exe java
```

Configurer `JAVA_HOME` sur le dossier du JDK et ajouter `%JAVA_HOME%\bin` au Path. La fonction de démarrage de Spark cherche `winutils.exe` et `hadoop.dll` dans `%HADOOP_HOME%\bin`, puis dans `C:\hadoop\bin`. Utiliser des binaires dont la provenance a été vérifiée. Pour le dossier par défaut, définir `HADOOP_HOME` sur `C:\hadoop`. Rouvrir VS Code après toute modification des variables Windows.

## 2. Récupérer le projet

### Première installation

Dans Git Bash, ouvrir le dossier qui accueillera le projet. Après publication de la branche par l’équipe, exécuter les deux commandes suivantes.

```bash
git clone --branch feature/streaming https://github.com/maria94-crypto/SmartTraffic.git
cd SmartTraffic
```

### Dépôt déjà cloné

Depuis le dossier contenant `app.py`, vérifier les changements locaux avec `git status -sb`. Sauvegarder le travail en cours avant de changer de branche. Si la branche locale contient encore des modifications à publier, passer directement à l’étape 3.

```bash
git fetch origin
git switch feature/streaming
git pull --ff-only origin feature/streaming
```

Si Git indique que la branche distante est introuvable, vérifier sa publication et les droits d’accès. En cas de divergence, conserver les commits locaux et comparer les historiques avec l’équipe.

## 3. Installer les dépendances

Exécuter les commandes à la racine du projet. Créer l’environnement une seule fois, si `.venv` est absent.

```bash
py -3.11 -m venv .venv
```

Activer l’environnement dans Git Bash, puis installer les bibliothèques.

```bash
source .venv/Scripts/activate
python -m pip install -r requirements.txt
python -m pip check
```

Dans PowerShell, remplacer uniquement la ligne d’activation par la commande suivante.

```powershell
.\.venv\Scripts\Activate.ps1
```

## 4. Initialiser SQLite et lancer Streamlit

Au premier lancement, créer les tables et contrôler les fichiers de simulation.

```bash
python src/verifier_sqlite.py --init
python src/simulation.py --check
```

Le premier script teste les insertions dans une base temporaire, puis initialise `database/traffic.db`. Si la base existe, il en crée une sauvegarde dans `SmartTraffic_backups` sous le dossier utilisateur. Le deuxième script doit valider **2 204 fichiers CSV** dans l’ordre chronologique.

Pour lancer l’application à chaque session, activer l’environnement puis exécuter cette commande.

```bash
python -m streamlit run app.py
```

Ouvrir [localhost:8501](http://localhost:8501) ou l’adresse affichée dans le terminal. Laisser le terminal ouvert pendant la démonstration.

## 5. Parcourir les cinq écrans

| Écran | Manipulation et résultat attendu |
|---|---|
| Accueil | Vérifier les 40 575 observations et le menu de navigation. |
| Data Analysis | Filtrer les dates et la météo, consulter la carte des heures de pointe et télécharger le CSV filtré. |
| Traffic Prediction | Choisir une observation et cliquer sur Predict Traffic. Modifier la météo pour comparer deux prévisions à H+1. Le premier calcul charge Spark et le modèle. |
| Congestion Detection | Comparer les quantiles et K-Means, puis consulter les risques et les alertes. |
| Real-Time Monitoring | Cliquer sur Démarrer. Observer la progression, les volumes, la météo, le risque, les alertes et les performances. Cliquer sur Arrêter et attendre la fin du traitement. |

**Exemple de lecture.** À 08 h, la prévision concerne 09 h. Pour mesurer son erreur, la comparer au volume observé à 09 h. Les seuils calculés sur l’entraînement sont de 1 204, 4 932 et 5 822 véhicules par heure. Une alerte apparaît dès 4 932 véhicules prévus par heure. Les premières heures simulées peuvent donc ne produire aucune alerte.

## 6. Arrêter, reprendre et vérifier le flux

Le bouton Démarrer lance le simulateur et le traitement Spark. Éviter de lancer un deuxième processus en parallèle. Après Arrêter, attendre la fin des lots avant de fermer Streamlit avec Ctrl+C. Au prochain démarrage, conserver ensemble les éléments suivants.

| Élément local | Rôle |
|---|---|
| `data/streaming/input/` | CSV déjà déposés |
| `data/streaming/checkpoints/` | Progression mémorisée par Spark |
| `database/traffic.db` | Observations, prévisions, alertes et statistiques |

Ces éléments sont générés sur chaque poste et restent hors de Git. Si des fichiers sont en attente après une interruption, arrêter le flux puis lancer une seule fois la commande suivante. Elle écrit dans la base locale.

```bash
python src/streaming.py --once
```

### Tests après une simulation

Exécuter les contrôles lorsque le flux est arrêté. Les nombres de messages et d’alertes dépendent de la durée de la simulation.

```bash
python tests/verifier_equipe.py
python tests/test_streaming.py
```

Le premier script contrôle la structure, les CSV et SQLite. Le second vérifie notamment les doublons, les heures cibles et les alertes. Il actualise `results/streaming_metrics.csv`.

### Comparer les performances avant et après optimisation

```bash
python tests/comparer_streaming.py --n 10
```

Chaque essai utilise une copie temporaire des dix premiers CSV. Vérifier que chaque version annonce dix fichiers et commence à `traffic_00001`. Si le comparateur annonce 2 204 fichiers, interrompre avec Ctrl+C et vérifier que le sous-processus utilise le répertoire temporaire `cwd=w`. Le comparatif est enregistré dans `results/comparaison_streaming_pc.csv`. Sauvegarder les mesures précédentes avant de relancer les tests pour les conserver.

## 7. Comprendre et reproduire les quatre parties

Dans VS Code, sélectionner le noyau Python de `.venv`. Pour reproduire toute la chaîne, suivre l’ordre indiqué. Les notebooks de préparation et d’apprentissage peuvent remplacer les sorties existantes. Sauvegarder les résultats utiles avant réexécution.

| Partie | Notebook | Traitement et fichiers principaux |
|---|---|---|
| P1 | [01_EDA_Preprocessing](notebooks/01_EDA_Preprocessing.ipynb) | Nettoyage avec `src/preprocessing.py`, analyse, Parquet partitionné et CSV horaires dans `data/streaming/ready/`. |
| P2 | [02_Traffic_Prediction](notebooks/02_Traffic_Prediction.ipynb) | Variables historiques et calendaires, comparaison des modèles Spark ML, Random Forest dans `models/best_model/`. |
| P3 | [03_Congestion_Detection](notebooks/03_Congestion_Detection.ipynb) | Seuils dans `models/thresholds.json`, clustering dans `models/kmeans_spark/` et normalisation dans `models/scaler_spark/`. |
| P4 | [04_Structured_Streaming](notebooks/04_Structured_Streaming.ipynb) | Reprise sur une copie temporaire. Vérifier le passage de 24 à 27 heures uniques. Exécuter le comparatif avant la cellule de visualisation des performances. |

Le modèle de P2 utilise `src/feature_engineering.py` et `src/prediction.py`. Les quantiles pilotent les alertes dans `src/congestion.py`. K-Means sert à explorer les groupes de volumes. Sans vitesse ni durée de trajet, un volume élevé indique un risque de congestion.

Le script `src/simulation.py` publie les fichiers. `src/streaming.py` traite les micro-lots et utilise `src/database.py` pour enregistrer les résultats. La page de suivi lit les tables `live_traffic`, `live_alerts` et `stream_stats`. L’accueil et la navigation sont définis dans `app.py`, les quatre pages dans `pages/` et le thème dans `.streamlit/config.toml` et `src/ui.py`.

## Dépannage

| Symptôme | Vérification |
|---|---|
| PowerShell ne reconnaît pas `source` | Utiliser la commande PowerShell de l’étape 3. |
| Module Python introuvable | Vérifier l’environnement actif avec `python -c "import sys; print(sys.executable)"`, puis reprendre l’étape 3. |
| Java gateway ou erreur NativeIO | Vérifier le JDK, les deux fichiers natifs Hadoop et les variables de l’étape 1. |
| Le compteur ne progresse plus | Ouvrir Journal Spark, consulter `data/streaming/streaming.log` et vérifier qu’un seul processus traite le flux. |
| Le nombre de CSV dépasse le nombre de lignes en base | Attendre la fin des lots. Si l’écart persiste après l’arrêt, suivre l’étape 6. |

Pour la démonstration en groupe, consulter le [guide de l’équipe](GUIDE_EQUIPE.md) et le [guide du streaming](DEMARRAGE_P4.md).
