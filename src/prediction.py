"""
SmartTraffic - Personne 2 : pipeline Spark ML, évaluation et prédiction.

    build_pipeline(regressor)          StringIndexer -> OneHotEncoder -> VectorAssembler -> modèle
    evaluate(pred_df)                  MAE, RMSE, R²
    load_model(path)                   charge models/best_model/ (PipelineModel)
    predict(model, features_df)        ajoute `predicted_volume` (>= 0)
    predict_next_hour(spark, model, history, overrides)
                                       prédiction de t+1h pour la dernière observation d'un
                                       historique pandas, avec météo modifiable (scénario)
    feature_importances(model)         importance des variables (modèles à arbres)
"""

from __future__ import annotations

from typing import Dict, Optional

import pandas as pd
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from feature_engineering import (
    CATEGORICAL_FEATURES, NUMERIC_FEATURES, ONEHOT_NUMERIC_FEATURES, TARGET,
    prepare_streaming_features,
)

PREDICTION_COL = "prediction"


def build_pipeline(regressor) -> Pipeline:
    """Pipeline complet. Le même pipeline (sauvegardé après entraînement) est réutilisé
    tel quel en streaming : il suffit de lui fournir les colonnes de build_features()."""
    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
                for c in CATEGORICAL_FEATURES]
    ohe_inputs = [f"{c}_idx" for c in CATEGORICAL_FEATURES] + ONEHOT_NUMERIC_FEATURES
    encoder = OneHotEncoder(inputCols=ohe_inputs, outputCols=[f"{c}_ohe" for c in ohe_inputs],
                            handleInvalid="keep")
    assembler = VectorAssembler(inputCols=NUMERIC_FEATURES + [f"{c}_ohe" for c in ohe_inputs],
                                outputCol="features", handleInvalid="skip")
    regressor = regressor.setFeaturesCol("features").setLabelCol(TARGET).setPredictionCol(PREDICTION_COL)
    return Pipeline(stages=indexers + [encoder, assembler, regressor])


def evaluate(pred_df: DataFrame, label: str = TARGET, prediction: str = PREDICTION_COL) -> Dict[str, float]:
    ev = RegressionEvaluator(labelCol=label, predictionCol=prediction)
    return {m: ev.setMetricName(m).evaluate(pred_df) for m in ("mae", "rmse", "r2")}


def load_model(path: str) -> PipelineModel:
    return PipelineModel.load(path)


def predict(model: PipelineModel, features_df: DataFrame) -> DataFrame:
    """Applique le pipeline et ajoute `predicted_volume` (arrondi, jamais négatif)."""
    out = model.transform(features_df)
    return out.withColumn("predicted_volume",
                          F.round(F.greatest(F.col(PREDICTION_COL), F.lit(0.0)), 0))


def predict_next_hour(spark: SparkSession, model: PipelineModel, history: pd.DataFrame,
                      overrides: Optional[Dict] = None) -> Dict:
    """Prédit le volume de l'heure suivant la DERNIÈRE observation de `history`
    (DataFrame pandas avec au moins 168 h d'historique pour les variables de retard).

    overrides : valeurs à substituer dans la dernière observation pour simuler un
    scénario, ex. {"weather_main": "Snow", "temperature": -10, "snow_1h": 2.0}.
    """
    hist = history.copy().sort_values("date_time").reset_index(drop=True)
    if overrides:
        for k, v in overrides.items():
            hist.loc[hist.index[-1], k] = v
    feats = prepare_streaming_features(spark, hist)
    row = predict(model, feats).select(
        "date_time", "prediction_time", "traffic_volume", "predicted_volume",
        "lag_1", "lag_23", "lag_167", "rolling_mean_24",
    ).first()
    if row is None:
        raise ValueError("Variables historiques incomplètes : il faut les 168 h précédentes.")
    return row.asDict()


def feature_names(model: PipelineModel, sample_df: DataFrame) -> list:
    """Noms des composantes du vecteur `features` (lus dans les métadonnées ML)."""
    meta = model.transform(sample_df.limit(1)).schema["features"].metadata["ml_attr"]["attrs"]
    attrs = sorted((a for group in meta.values() for a in group), key=lambda a: a["idx"])
    return [a["name"] for a in attrs]


def feature_importances(model: PipelineModel, sample_df: DataFrame, top: Optional[int] = None) -> pd.DataFrame:
    """Importance des variables pour RandomForest / GBT. Les colonnes one-hot d'une même
    variable (ex. hour_ohe_7, hour_ohe_8...) sont regroupées sous un seul nom."""
    reg = model.stages[-1]
    if not hasattr(reg, "featureImportances"):
        raise ValueError("Le modèle n'est pas un modèle à arbres.")
    imp = reg.featureImportances.toArray()
    names = feature_names(model, sample_df)
    df = pd.DataFrame({"feature": names, "importance": imp})
    df["feature"] = df["feature"].str.replace(r"(_idx)?_ohe_.*$", "", regex=True)
    df = df.groupby("feature", as_index=False)["importance"].sum()
    df = df.sort_values("importance", ascending=False).reset_index(drop=True)
    return df.head(top) if top else df
