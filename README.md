# SmartTraffic — Prédiction du trafic urbain et détection de la congestion

Projet Big Data (PySpark, Spark ML, Structured Streaming, Parquet, SQLite, Streamlit) sur le dataset
[Metro Interstate Traffic Volume](https://archive.ics.uci.edu/dataset/492/metro+interstate+traffic+volume).

> État : parties **Personne 1** (préparation, EDA, stockage, accueil, page 1) et **Personne 2**
> (feature engineering, modèles, page 2) livrées. Pages 3 et 4 : à intégrer.

## Installation locale (VS Code)

Prérequis : Python 3.10+ et **Java 17 ou 21** (`java -version`).

```bash
python -m venv .venv
source .venv/bin/activate          # Windows : .venv\Scripts\activate
pip install -r requirements.txt
```

## Exécution

```bash
# 1. Préparation des données (Personne 1) -> Parquet + CSV de simulation
python src/preprocessing.py --raw data/raw/Metro_Interstate_Traffic_Volume.csv.gz --out .

# 2. Notebooks (ou les exécuter sur Kaggle)
jupyter notebook notebooks/

# 3. Application
streamlit run app.py
```

### Windows : winutils.exe et hadoop.dll (obligatoire)
Spark utilise Hadoop pour lire et écrire des fichiers (Parquet, modèle sauvegardé). Sous Windows, il lui faut
deux fichiers natifs, sinon l'erreur `UnsatisfiedLinkError ... NativeIO$Windows.access0` apparaît.

1. Télécharger `winutils.exe` **et** `hadoop.dll` pour Hadoop 3.3 ou 3.4, par exemple dans le dossier
   `hadoop-3.3.6/bin` du dépôt GitHub `cdarlint/winutils`.
2. Les copier dans `C:\hadoop\bin\`.
3. (Recommandé) Définir les variables d'environnement, dans PowerShell :
   ```powershell
   setx HADOOP_HOME "C:\hadoop"
   setx PATH "$env:PATH;C:\hadoop\bin"
   ```
4. **Fermer tous les terminaux et VS Code**, les rouvrir, réactiver `.venv`, relancer `streamlit run app.py`.

Le code (`create_spark_session`) trouve aussi les fichiers tout seul dans `C:\hadoop\bin` s'ils y sont.
Si l'erreur persiste : installer le *Microsoft Visual C++ Redistributable* (x64), dont `hadoop.dll` a besoin.

### Sur Kaggle
1. Ajouter le dataset UCI en entrée (ou l'uploader comme dataset Kaggle).
2. Uploader le dossier `src/` comme dataset Kaggle (ex. `smarttraffic-src`) et l'ajouter en entrée.
3. Première cellule : `!pip install -q pyspark`. Les notebooks détectent `/kaggle/input` et écrivent dans `/kaggle/working`.
4. Notebook 02 : ajouter la **sortie du notebook 01** en entrée (*Add Input → Notebook output*).

## Fichiers partagés entre membres

| Fichier | Produit par | Contenu |
|---|---|---|
| `data/processed/cleaned_traffic.parquet/` | P1 | 40 575 heures nettoyées, partitionnées par `periode` |
| `data/processed/columns_doc.csv` | P1 | documentation des colonnes et types |
| `data/streaming/streaming_data.csv` | P1 | juillet–septembre 2018 (2 204 h), trié |
| `data/streaming/ready/traffic_NNNNN_*.csv` | P1 | 1 fichier = 1 heure, ordre alphabétique = ordre chronologique |
| `models/best_model/` | P2 | `PipelineModel` Spark (indexation + one-hot + assemblage + régresseur) |
| `results/predictions.csv` | P2 | prédictions du test : `date_time` (heure ciblée), `actual_volume`, `predicted_volume`, `absolute_error`, … |
| `results/metrics.csv` | P2 | MAE / RMSE / R² validation et test, baselines incluses |
| `results/feature_importance.csv` | P2 | importance des variables (RF, GBT) |
| `results/hyperparameter_search.csv` | P2 | toutes les combinaisons testées |

### Division chronologique (colonne `periode`)

| periode | dates | heures |
|---|---|---|
| train | 02/10/2012 – 31/12/2016 | 25 329 |
| validation | 2017 | 8 713 |
| test | 01/2018 – 06/2018 | 4 329 |
| streaming | 07/2018 – 09/2018 | 2 204 |

### Contrat pour la Personne 4 (streaming)

```python
from preprocessing import STREAMING_SCHEMA            # schéma pour readStream().schema(...)
import feature_engineering as fe, prediction as pr

model = pr.load_model("models/best_model")
history = spark.read.parquet(PARQUET).filter("periode = 'test'").toPandas().tail(fe.HISTORY_HOURS + 24)

def process(batch_df, batch_id):
    global history
    pdf = batch_df.toPandas()
    history = fe.update_history(history, pdf)
    feats = fe.prepare_streaming_features(spark, history, pdf["date_time"])
    preds = pr.predict(model, feats)     # prediction_time, predicted_volume, temperature, weather_main, ...
    # -> detect_congestion() / insert_traffic() de la Personne 3
```

### Contrat pour la Personne 3
`results/predictions.csv` : appliquer `detect_congestion()` à `actual_volume` et à `predicted_volume`
pour comparer les niveaux réels et prévus. Les quantiles se calculent sur
`spark.read.parquet(...).filter("periode = 'train'")`.

## Structure

```
SmartTraffic/
├── app.py                      # menu + accueil (P1)
├── pages/1_Data_Analysis.py    # P1
├── pages/2_Traffic_Prediction.py  # P2
├── .streamlit/config.toml      # thème commun (P1)
├── src/preprocessing.py        # P1
├── src/ui.py                   # thème et helpers communs aux pages (P1)
├── src/feature_engineering.py  # P2
├── src/prediction.py           # P2
├── notebooks/01_EDA_Preprocessing.ipynb   # P1
├── notebooks/02_Traffic_Prediction.ipynb  # P2
├── data/ models/ results/ reports/
└── rapport/                    # parties du rapport P1 et P2
```
