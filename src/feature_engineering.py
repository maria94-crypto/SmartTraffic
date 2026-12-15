"""
SmartTraffic - Personne 2 : Feature Engineering (Spark).

Principe : à l'instant t (observation reçue), on prédit le volume de l'heure suivante t+1h.

Toutes les variables historiques sont calculées **par le temps** (jointure sur
date_time - k heures) et non par position de ligne : le dataset contient des heures
manquantes, un simple lag() décalerait donc parfois de plusieurs heures ou jours.
Si l'heure de référence n'existe pas, la variable vaut null et la ligne est écartée
de l'entraînement.

Variables produites
    prediction_time            t + 1h (heure ciblée)
    hour, day_of_week, month,  variables calendaires de l'HEURE CIBLÉE (connues à l'avance)
    is_weekend, is_holiday,
    hour_sin, hour_cos
    temperature, rain_1h,      météo observée à t
    snow_1h, clouds_all,
    weather_main
    traffic_volume             volume observé à t
    lag_1, lag_2, lag_3        volumes à t-1h, t-2h, t-3h
    lag_23                     volume à t-23h = même heure que la cible, la veille
    lag_167                    volume à t-167h = même heure que la cible, la semaine passée
    rolling_mean_3             moyenne des volumes sur [t-2h, t]
    rolling_mean_24            moyenne des volumes sur [t-23h, t]
    rolling_std_24             écart-type des volumes sur [t-23h, t]
    target                     volume réel à t+1h (variable à prédire)

Fonctions pour le streaming (Personne 4)
    HISTORY_HOURS                       nombre d'heures d'historique à conserver
    update_history(history, new_rows)   ajoute les nouvelles observations à un historique pandas
    prepare_streaming_features(...)     calcule les variables des nouvelles lignes à partir
                                        de l'historique
"""

from __future__ import annotations

from typing import Iterable, Optional

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

LAG_HOURS = [1, 2, 3, 23, 167]
HISTORY_HOURS = max(LAG_HOURS) + 1          # 168 h = 7 jours d'historique

NUMERIC_FEATURES = [
    "traffic_volume",
    "lag_1", "lag_2", "lag_3", "lag_23", "lag_167",
    "rolling_mean_3", "rolling_mean_24", "rolling_std_24",
    "temperature", "rain_1h", "snow_1h", "clouds_all",
    "hour", "day_of_week", "month", "is_weekend", "is_holiday",
    "hour_sin", "hour_cos",
]
CATEGORICAL_FEATURES = ["weather_main"]        # StringIndexer + OneHotEncoder
ONEHOT_NUMERIC_FEATURES = ["hour", "day_of_week"]  # déjà numériques -> OneHotEncoder direct
TARGET = "target"

# Colonnes minimales attendues en entrée (format du Parquet / des CSV de streaming)
INPUT_COLUMNS = [
    "date_time", "holiday", "temperature", "rain_1h", "snow_1h", "clouds_all",
    "weather_main", "weather_description", "traffic_volume",
]

def _ts_plus_hours(col: str, hours: int):
    return (F.col(col).cast("long") + hours * 3600).cast("timestamp")


def add_calendar_features(df: DataFrame, ts_col: str = "prediction_time") -> DataFrame:
    """Variables calendaires calculées sur l'heure ciblée."""
    import math
    return (
        df.withColumn("hour", F.hour(ts_col))
        .withColumn("day_of_week", ((F.dayofweek(ts_col) + 5) % 7) + 1)   # 1 = lundi
        .withColumn("month", F.month(ts_col))
        .withColumn("is_weekend", (F.col("day_of_week") >= 6).cast("int"))
        .withColumn("hour_sin", F.sin(2 * math.pi * F.col("hour") / 24))
        .withColumn("hour_cos", F.cos(2 * math.pi * F.col("hour") / 24))
    )


def build_features(df: DataFrame, with_target: bool = True) -> DataFrame:
    """Construit toutes les variables à partir d'un DataFrame horaire nettoyé
    (colonnes INPUT_COLUMNS au minimum). Retourne une ligne par observation t."""
    base = df.select(*[c for c in df.columns if c in INPUT_COLUMNS + ["periode"]])
    if "holiday" in base.columns:
        base = base.withColumn("holiday", F.coalesce("holiday", F.lit("None")))
    else:
        base = base.withColumn("holiday", F.lit("None"))

    vol = base.select("date_time", "traffic_volume")
    out = base.withColumn("prediction_time", _ts_plus_hours("date_time", 1))

    # Variables de retard : jointure sur l'heure exacte t - k
    for k in LAG_HOURS:
        lag = vol.select(_ts_plus_hours("date_time", k).alias("date_time"),
                         F.col("traffic_volume").alias(f"lag_{k}"))
        out = out.join(lag, "date_time", "left")

    # Moyennes glissantes sur une fenêtre de TEMPS (rangeBetween en secondes)
    ts = F.col("date_time").cast("long")
    w3 = Window.orderBy(ts).rangeBetween(-2 * 3600, 0)
    w24 = Window.orderBy(ts).rangeBetween(-23 * 3600, 0)
    out = (
        out.withColumn("rolling_mean_3", F.avg("traffic_volume").over(w3))
        .withColumn("rolling_mean_24", F.avg("traffic_volume").over(w24))
        .withColumn("rolling_std_24", F.coalesce(F.stddev("traffic_volume").over(w24), F.lit(0.0)))
        .withColumn("_n24", F.count("traffic_volume").over(w24))
    )
    # moyenne 24h jugée fiable seulement si au moins 18 heures sur 24 sont présentes
    out = out.withColumn("rolling_mean_24", F.when(F.col("_n24") >= 18, F.col("rolling_mean_24"))).drop("_n24")

    # Jour férié de l'heure ciblée : celui de la date de prediction_time si connu
    hol_by_day = (base.select(F.to_date("date_time").alias("_d"),
                              (F.col("holiday") != "None").cast("int").alias("_h"))
                  .groupBy("_d").agg(F.max("_h").alias("_hol_target")))
    out = (out.join(hol_by_day, F.to_date("prediction_time") == F.col("_d"), "left")
           .withColumn("is_holiday", F.coalesce("_hol_target", (F.col("holiday") != "None").cast("int")))
           .drop("_d", "_hol_target"))

    out = add_calendar_features(out, "prediction_time")

    if with_target:
        tgt = vol.select(_ts_plus_hours("date_time", -1).alias("date_time"),
                         F.col("traffic_volume").cast("double").alias(TARGET))
        out = out.join(tgt, "date_time", "left")

    for c in ["traffic_volume"] + [f"lag_{k}" for k in LAG_HOURS]:
        out = out.withColumn(c, F.col(c).cast("double"))
    return out.orderBy("date_time")


def drop_incomplete(df: DataFrame, with_target: bool = True) -> DataFrame:
    """Écarte les lignes dont une variable (ou la cible) n'a pas pu être calculée."""
    cols = NUMERIC_FEATURES + CATEGORICAL_FEATURES + ([TARGET] if with_target else [])
    return df.dropna(subset=cols)


def split_by_period(df: DataFrame):
    """Retourne (train, validation, test) selon la colonne `periode` de la Personne 1.
    La période d'une ligne est celle de son observation t."""
    return tuple(df.filter(F.col("periode") == p) for p in ("train", "validation", "test"))


# --------------------------------------------------------------------------------------
# Streaming (Personne 4)
# --------------------------------------------------------------------------------------

def update_history(history: Optional[pd.DataFrame], new_rows: pd.DataFrame,
                   max_hours: int = HISTORY_HOURS + 24) -> pd.DataFrame:
    """Ajoute les nouvelles observations à l'historique pandas, supprime les doublons
    d'heure (la plus récente gagne) et ne garde que les `max_hours` dernières heures."""
    new_rows = new_rows.copy()
    new_rows["date_time"] = pd.to_datetime(new_rows["date_time"])
    hist = new_rows if history is None or history.empty else pd.concat([history, new_rows])
    hist = hist.drop_duplicates("date_time", keep="last").sort_values("date_time")
    limit = hist["date_time"].max() - pd.Timedelta(hours=max_hours)
    return hist[hist["date_time"] > limit].reset_index(drop=True)


def prepare_streaming_features(spark: SparkSession, history: pd.DataFrame,
                               new_times: Optional[Iterable] = None) -> DataFrame:
    """Calcule les variables du modèle pour les observations `new_times` (par défaut :
    la dernière heure de l'historique) à partir de l'historique pandas qui doit déjà
    contenir ces nouvelles observations (voir update_history).

    Exemple dans foreachBatch :
        history = update_history(history, batch_df.toPandas())
        feats = prepare_streaming_features(spark, history, batch_pdf["date_time"])
        preds = predict(model, feats)
    """
    hist = history[[c for c in INPUT_COLUMNS if c in history.columns]].copy()
    hist["date_time"] = pd.to_datetime(hist["date_time"])
    if new_times is None:
        new_times = [hist["date_time"].max()]
    new_times = pd.to_datetime(pd.Series(list(new_times))).dt.strftime("%Y-%m-%d %H:%M:%S").tolist()

    sdf = spark.createDataFrame(hist)
    sdf = sdf.withColumn("date_time", F.col("date_time").cast("timestamp"))
    feats = build_features(sdf, with_target=False)
    return feats.filter(F.date_format("date_time", "yyyy-MM-dd HH:mm:ss").isin(new_times))
