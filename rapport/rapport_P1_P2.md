---
title: "SmartTraffic — Parties du rapport : Personne 1 et Personne 2"
subtitle: "Dataset, nettoyage, analyse exploratoire, stockage Parquet · Feature engineering, modélisation et évaluation"
lang: fr
---

# Partie Personne 1 — Données, préparation et analyse exploratoire

## 1. Présentation du dataset

Le dataset **Metro Interstate Traffic Volume** (UCI Machine Learning Repository, n° 492) contient le volume
**horaire** de véhicules circulant sur l'autoroute **I‑94 en direction de l'ouest**, mesuré par la station ATR 301
du Minnesota Department of Transportation, située entre Minneapolis et St Paul. Il est enrichi de données
météorologiques (OpenWeatherMap) et des jours fériés.

| Élément | Valeur |
|---|---|
| Fichier | `Metro_Interstate_Traffic_Volume.csv.gz` (405 Ko compressé) |
| Lignes brutes | 48 204 |
| Période | 02/10/2012 09:00 → 30/09/2018 23:00 |
| Variable cible | `traffic_volume` (véhicules / heure, de 0 à 7 280) |

| Colonne brute | Type | Description |
|---|---|---|
| `holiday` | texte | nom du jour férié, `None` sinon |
| `temp` | réel | température en Kelvin |
| `rain_1h`, `snow_1h` | réel | pluie / neige tombée pendant l'heure (mm) |
| `clouds_all` | entier | couverture nuageuse (%) |
| `weather_main` | texte | catégorie météo (11 valeurs : Clouds, Clear, Rain, Snow, Mist…) |
| `weather_description` | texte | description détaillée (38 valeurs) |
| `date_time` | date‑heure | heure de l'observation (heure locale) |
| `traffic_volume` | entier | nombre de véhicules pendant l'heure |

## 2. Chargement avec PySpark

Le traitement est réalisé avec **PySpark 4.0** (`src/preprocessing.py`, notebook `01_EDA_Preprocessing.ipynb`).
Le CSV est lu avec un **schéma explicite** (types garantis, pas de passe d'inférence) et `date_time` est converti
en `timestamp`. La session Spark est configurée en **UTC** : sans cela, les changements d'heure été/hiver
feraient apparaître de fausses heures manquantes ou dupliquées.

## 3. Nettoyage

### 3.1 Valeurs manquantes
Aucune cellule n'est vide. En revanche, `holiday` vaut `None` (texte) pour 99,9 % des lignes : il s'agit des jours
ordinaires et non de données perdues. Le nom du jour férié n'est renseigné **qu'à l'heure de minuit** ; il est donc
**propagé à toute la journée** et une variable binaire `is_holiday` est créée.

### 3.2 Doublons
- **17 doublons exacts** supprimés.
- **7 612 lignes supplémentaires** partagent un horodatage déjà présent : lorsque plusieurs phénomènes météo
  coexistent (ex. *Rain* et *Drizzle* à la même heure), le dataset ajoute une ligne par phénomène, avec des mesures
  numériques et un volume identiques. On conserve **une seule ligne par heure**, sinon ces heures seraient
  surpondérées dans l'analyse et l'apprentissage.

### 3.3 Valeurs aberrantes
| Variable | Constat | Traitement |
|---|---|---|
| `temp` | 10 heures à 0 K (−273 °C) : défaut de capteur | remplacées par la dernière valeur valide (*forward fill*) |
| `rain_1h` | 9 831 mm en une heure (valeur suivante : 55 mm) | idem |
| `traffic_volume` | aucune valeur hors des bornes de Tukey (IQR) ; les faibles volumes sont nocturnes | conservées |

Seules les valeurs **physiquement impossibles** sont corrigées. Aucune ligne n'est supprimée pour ne pas créer de
nouveaux trous dans la série.

![Distribution des variables brutes : températures à 0 K et pluie de 9 831 mm](../reports/figures/p1_outliers_bruts.png)

### 3.4 Conversion et colonnes ajoutées
La température est convertie en **degrés Celsius** (`temperature`, de −29,8 °C à 36,9 °C). Des colonnes calendaires
sont ajoutées pour l'analyse : `date`, `year`, `month`, `day`, `hour`, `day_of_week` (1 = lundi), `day_name`,
`is_weekend`.

### 3.5 Heures manquantes
Sur 52 551 heures attendues entre la première et la dernière observation, **40 575 sont présentes** :
**11 976 heures (22,8 %) manquent**, réparties en 2 588 trous. La plupart durent une à quelques heures, mais
une coupure de **7 386 heures (août 2014 → juin 2015, ≈ 10 mois)** domine.

![Complétude mensuelle de la série](../reports/figures/p1_completude.png)

**Choix :** ces heures ne sont **pas imputées**. Reconstituer 10 mois de trafic fausserait l'analyse et
l'apprentissage. Les variables historiques de la Personne 2 sont calculées **par le temps** (valeur exacte à
*t − k heures*) et les lignes dont l'historique est incomplet sont écartées.

**Résultat du nettoyage : 40 575 lignes, une par heure, 19 colonnes, aucune valeur manquante.**

## 4. Analyse exploratoire

### 4.1 Statistiques descriptives

| Statistique | `traffic_volume` | `temperature` (°C) |
|---|---|---|
| Moyenne | 3 291 | 8,2 |
| Écart‑type | 1 985 | 13,1 |
| Minimum | 0 | −29,8 |
| Médiane | 3 427 | 9,7 |
| Maximum | 7 280 | 36,9 |

La distribution du volume est **bimodale** : un mode de faibles valeurs (nuit) et un large plateau entre 4 000 et
6 000 véhicules/h (journée).

![Distribution du volume horaire](../reports/figures/p1_distribution.png)

### 4.2 Influence de l'heure et du jour

L'heure est le premier facteur explicatif. En semaine, deux pointes apparaissent : **7 h (≈ 6 060 véh/h)** et
**16 h (≈ 6 240 véh/h)** ; le minimum se situe vers **2 h (≈ 300 véh/h)**. Le week‑end, la courbe ne présente
qu'une bosse vers 13 h (≈ 4 400 véh/h).

![Trafic moyen par heure, semaine et week-end](../reports/figures/p1_heure_semaine_weekend.png)

![Heatmap des heures de pointe](../reports/figures/p1_heatmap_heures_pointe.png)

Le volume moyen est de **3 560 véh/h en semaine contre 2 620 le week‑end (−26 %)** ; le dimanche est le jour le
plus calme, le vendredi le plus chargé. Les **jours fériés** tombant en semaine ressemblent à un dimanche :
≈ 3 590 véh/h entre 6 h et 18 h contre ≈ 5 300 un jour ouvré normal (−32 %). La saisonnalité mensuelle est
modérée : décembre et janvier sont les mois les plus faibles (≈ 3 050), mai à août les plus élevés (≈ 3 400).

![Volume moyen par jour et par mois](../reports/figures/p1_jour_mois.png)

![Jours fériés et jours ouvrés](../reports/figures/p1_jours_feries.png)

### 4.3 Influence de la météo

Comparées sur toutes les heures, les catégories météo semblent très différentes, mais cet écart reflète surtout
**le moment** où elles surviennent (le brouillard et la brume sont fréquents la nuit). À heure comparable (jours
ouvrés, 6 h–18 h), la plupart donnent un trafic quasi identique (≈ 5 250 véh/h) ; **seule la neige le réduit
nettement (≈ 4 850, −8 %)**. La pluie n'a presque pas d'effet et la température un effet faible (trafic plus bas
par grand froid). La variable `snow_1h` est presque toujours nulle : `weather_main = Snow` est un meilleur
indicateur.

![Volume moyen par condition météo](../reports/figures/p1_meteo.png)

![Température et précipitations](../reports/figures/p1_temperature_precipitations.png)

## 5. Stockage Parquet et préparation des fichiers communs

### 5.1 Division chronologique
Une colonne `periode` identifie chaque ensemble ; aucune donnée future n'est utilisée pour entraîner un modèle
évalué sur le passé.

| `periode` | Dates | Heures | Utilisation |
|---|---|---|---|
| train | 02/10/2012 – 31/12/2016 | 25 329 | entraînement |
| validation | 01/01/2017 – 31/12/2017 | 8 713 | optimisation |
| test | 01/01/2018 – 30/06/2018 | 4 329 | évaluation finale |
| streaming | 01/07/2018 – 30/09/2018 | 2 204 | simulation temps réel |

### 5.2 Fichiers produits
- **`data/processed/cleaned_traffic.parquet/`** : format colonnaire compressé, schéma conservé, **partitionné par
  `periode`**. Un membre qui lit `filter("periode = 'train'")` ne lit physiquement que ce répertoire
  (*partition pruning*).
- **`data/streaming/streaming_data.csv`** : les 2 204 heures de juillet à septembre 2018, triées.
- **`data/streaming/ready/`** : **2 204 petits fichiers** (`traffic_00001_2018-07-01_00h.csv`, …), un par heure.
  La numérotation sur 5 chiffres garantit que l'ordre alphabétique est l'ordre chronologique ; le simulateur de la
  Personne 4 dépose un fichier toutes les 5 s (5 s réelles = 1 h simulée).
- **`data/processed/columns_doc.csv`** : documentation des 19 colonnes et de leurs types.

### 5.3 Contrôle qualité
La fonction `verify_saved_data()` relit les fichiers sauvegardés et vérifie : absence de valeurs nulles et d'heures
en double, présence de toutes les colonnes, plages physiques plausibles, cohérence des dates de chaque période,
nombre de lignes du CSV de streaming, tri chronologique et contenu complet du dossier `ready/`. **Tous les contrôles
sont passés.**

## 6. Application Streamlit — accueil et page « Data Analysis »

- **`app.py`** : menu de navigation (`st.navigation`), présentation du projet, indicateurs généraux du dataset,
  cartes des quatre fonctionnalités. Les pages 3 et 4 apparaissent dans le menu dès que leurs fichiers existent.
- **Thème commun** : `.streamlit/config.toml` (couleurs, police) et `src/ui.py` (palette, niveaux de risque, style
  des graphiques Plotly, cartes). Chaque page appelle `setup_page()` pour un rendu identique.
- **`pages/1_Data_Analysis.py`** : chargement du Parquet ; statistiques (lignes, colonnes, valeurs manquantes,
  heures absentes) ; filtres par période, météo, jour, ensemble, heure et jours fériés ; trafic par heure, par jour
  et par mois ; comparaison semaine/week‑end ; heatmap des heures de pointe ; influence de la météo (à heure égale
  ou non) ; évolution temporelle ; téléchargement CSV des données filtrées.

\newpage

# Partie Personne 2 — Feature engineering, prédiction et performances

## 7. Formulation du problème

À l'instant *t*, quand une observation arrive, on prédit le **volume de l'heure suivante *t + 1***. C'est une
régression sur série temporelle ; l'évaluation respecte l'ordre du temps (train 2012‑2016, validation 2017,
test S1 2018).

## 8. Feature engineering (`src/feature_engineering.py`)

| Groupe | Variables | Justification |
|---|---|---|
| Calendrier de l'heure **ciblée** | `hour`, `day_of_week`, `month`, `is_weekend`, `is_holiday`, `hour_sin`, `hour_cos` | connues à l'avance ; capturent les pointes et les jours atypiques |
| Météo observée à *t* | `temperature`, `rain_1h`, `snow_1h`, `clouds_all`, `weather_main` | effet secondaire (neige) |
| Retards (*lags*) | `traffic_volume` (t), `lag_1`, `lag_2`, `lag_3`, `lag_23` (même heure la veille), `lag_167` (même heure une semaine avant) | dynamique et saisonnalité journalière/hebdomadaire |
| Moyennes glissantes | `rolling_mean_3`, `rolling_mean_24`, `rolling_std_24` | niveau et volatilité récents |
| Cible | `target` = volume à *t + 1* | |

**Point méthodologique.** Avec 22,8 % d'heures manquantes, un `lag()` par position de ligne associerait parfois
des heures non consécutives. Les retards sont donc obtenus par **jointure sur `date_time − k heures`** et les
moyennes par une fenêtre `rangeBetween` exprimée en secondes. Si l'heure de référence n'existe pas, la variable vaut
null et la ligne est écartée (la moyenne sur 24 h exige au moins 18 heures présentes). Il reste 17 742 lignes
d'entraînement, 8 517 de validation et 4 261 de test. Une vérification dans le notebook confirme que `lag_1`
correspond toujours au volume de l'heure précédente.

**Encodage.** `weather_main` passe par `StringIndexer` puis `OneHotEncoder` ; `hour` et `day_of_week` sont aussi
encodés en one‑hot (utile au modèle linéaire). Un `VectorAssembler` regroupe toutes les variables.

![Corrélation des variables avec la cible](../reports/figures/p2_correlations_cible.png)

## 9. Modélisation avec Spark ML (`src/prediction.py`)

Chaque modèle est un **`Pipeline`** : `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → régresseur. Le
pipeline entier est sauvegardé, ce qui garantit que l'encodage appliqué en production (streaming) est identique à
celui de l'entraînement.

**Références (baselines)** : *persistance* (l'heure suivante = l'heure actuelle) et *saisonnière* (même heure, une
semaine avant).

**Optimisation des hyperparamètres** : `TrainValidationSplit` de Spark découpant au hasard, une recherche en grille
est faite à la main : entraînement sur 2012‑2016, score RMSE sur 2017.

| Modèle | Grille | Meilleure combinaison |
|---|---|---|
| Linear Regression | `regParam` ∈ {0 ; 0,1 ; 1}, `elasticNetParam` ∈ {0 ; 0,5} | regParam = 1, elasticNet = 0 |
| Random Forest | `numTrees` ∈ {60 ; 120}, `maxDepth` ∈ {8 ; 12} | 60 arbres, profondeur 12 |
| GBT | `maxIter` ∈ {60 ; 120}, `maxDepth` ∈ {4 ; 6} | 120 itérations, profondeur 6 |

Les meilleures configurations sont ensuite **réentraînées sur train + validation** puis évaluées une seule fois sur
le test. Le modèle final est choisi sur la **validation**, pas sur le test.

## 10. Évaluation des prédictions

| Modèle | MAE val. | RMSE val. | R² val. | MAE test | RMSE test | R² test |
|---|---|---|---|---|---|---|
| Persistance | 596 | 833 | 0,823 | 595 | 821 | 0,830 |
| Saisonnière (semaine −1) | 302 | 564 | 0,919 | 380 | 693 | 0,879 |
| Linear Regression | 243 | 351 | 0,969 | 244 | 352 | 0,969 |
| **Random Forest** | **159** | **246** | **0,985** | **161** | **249** | **0,984** |
| GBT | 168 | 258 | 0,983 | 170 | 271 | 0,981 |

Les trois modèles battent nettement les références. Le **Random Forest** est retenu : il réduit le RMSE de **64 %**
par rapport à la prévision saisonnière. Les scores de validation et de test sont très proches, signe d'une bonne
généralisation sans sur‑apprentissage.

![Comparaison des modèles sur le test](../reports/figures/p2_comparaison_modeles.png)

![Valeurs réelles et prédites, semaine du 5 mars 2018](../reports/figures/p2_reel_vs_predit_semaine.png)

### 10.1 Analyse des erreurs
- Erreur absolue médiane ≈ **100 véh/h** ; **81 %** des prédictions sont à moins de 10 % du volume réel.
- L'erreur dépend de l'heure : ≈ 30 véh/h la nuit contre ≈ 270–300 véh/h aux heures de transition (16 h, 21 h–22 h).
- Week‑ends et jours fériés sont un peu moins bien prédits (MAE ≈ 180–190 contre ≈ 155 en semaine).
- Les plus grosses erreurs correspondent à des **événements non observables** dans le dataset (ex. 21/05/2018 à 13 h :
  2 040 véh/h observés pour ≈ 4 800 prévus, vraisemblablement un incident), ainsi qu'aux épisodes de brouillard et
  de neige.

![Prédit contre réel et distribution des erreurs](../reports/figures/p2_dispersion_erreurs.png)

![Erreur moyenne par heure et par jour](../reports/figures/p2_erreurs_heure_jour.png)

### 10.2 Importance des variables
Pour le Random Forest, les variables dominantes sont `lag_167` (≈ 30 %), le volume actuel (≈ 26 %), l'heure ciblée
(`hour` et `hour_cos`, ≈ 26 % au total) et `lag_23` (≈ 7 %). La météo contribue peu, ce qui confirme l'analyse
exploratoire.

![Importance des variables](../reports/figures/p2_importance_variables.png)

## 11. Fichiers partagés et intégration

| Fichier | Contenu / usage |
|---|---|
| `models/best_model/` | `PipelineModel` Random Forest, chargé par la page 2 et par le streaming |
| `results/predictions.csv` | 4 261 prédictions du test : `date_time` (heure ciblée), `actual_volume`, `predicted_volume`, `absolute_error`, contexte (heure, jour, météo) — utilisé par la Personne 3 pour comparer niveaux réels et prévus |
| `results/metrics.csv` | MAE, RMSE, R² de validation et de test de tous les modèles |
| `results/feature_importance.csv`, `results/hyperparameter_search.csv` | importances et recherche d'hyperparamètres |
| `src/prediction.py` | `load_model()`, `predict()`, `predict_next_hour()` (prédiction avec scénario météo) |
| `src/feature_engineering.py` | `build_features()`, `update_history()`, `prepare_streaming_features()` pour le streaming |

Le chargement du modèle et la chaîne de streaming ont été testés dans le notebook : en rejouant les premiers
fichiers de `ready/`, chaque micro‑batch (mise à jour de l'historique, calcul des variables, prédiction) prend
≈ 1,6 s en local.

**Page Streamlit 2 (`pages/2_Traffic_Prediction.py`)** : formulaire de sélection d'une observation historique,
modification de la météo pour simuler un scénario, bouton *Predict Traffic* (modèle Spark chargé une fois et mis en
cache), comparaison avec la valeur réelle, tableau et graphique des performances des modèles, indicateurs MAE / RMSE
/ R², courbe réel/prédit sur une période choisie, importance des variables et analyse des erreurs.

## 12. Limites
- Le dataset ne contient ni accidents, ni travaux, ni événements : les ruptures soudaines restent imprévisibles.
- L'horizon de prédiction est d'une heure ; il faut 7 jours d'historique continu pour calculer toutes les variables.
- La météo utilisée est celle observée à *t* et non une prévision pour *t + 1*.
