"""
SmartTraffic - Personne 1 : chargement, nettoyage et stockage des données.

Fonctions réutilisables (notebook Kaggle 01_EDA_Preprocessing.ipynb et intégration locale) :

    create_spark_session()      -> SparkSession configurée (fuseau UTC)
    load_raw_data()             -> lecture du CSV brut avec un schéma explicite
    clean_data()                -> doublons, valeurs manquantes/aberrantes, Celsius, jours fériés
    find_missing_hours()        -> heures absentes de la série temporelle
    add_time_columns()          -> colonnes calendaires utiles pour l'EDA
    add_period_column()         -> colonne `periode` (train / validation / test / streaming)
    save_parquet()              -> data/processed/cleaned_traffic.parquet/
    export_streaming_files()    -> data/streaming/streaming_data.csv + data/streaming/ready/*.csv
    verify_saved_data()         -> contrôles qualité après sauvegarde
    run_pipeline()              -> enchaîne toutes les étapes

Schéma final (voir aussi COLUMNS_DOC) :
    date_time (timestamp), date, year, month, day, hour, day_of_week (1=lundi..7=dimanche),
    day_name, is_weekend, holiday, is_holiday, temperature (°C), rain_1h, snow_1h,
    clouds_all, weather_main, weather_description, traffic_volume, periode
"""

from __future__ import annotations

import os
import shutil
from typing import Dict, Optional

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# --------------------------------------------------------------------------------------
# Constantes partagées avec les autres membres
# --------------------------------------------------------------------------------------

RAW_SCHEMA = T.StructType([
    T.StructField("holiday", T.StringType(), True),
    T.StructField("temp", T.DoubleType(), True),
    T.StructField("rain_1h", T.DoubleType(), True),
    T.StructField("snow_1h", T.DoubleType(), True),
    T.StructField("clouds_all", T.IntegerType(), True),
    T.StructField("weather_main", T.StringType(), True),
    T.StructField("weather_description", T.StringType(), True),
    T.StructField("date_time", T.StringType(), True),
    T.StructField("traffic_volume", T.IntegerType(), True),
])

# Division chronologique imposée par le cahier des charges (bornes incluses).
PERIODS = {
    "train":      ("2012-10-01 00:00:00", "2016-12-31 23:59:59"),
    "validation": ("2017-01-01 00:00:00", "2017-12-31 23:59:59"),
    "test":       ("2018-01-01 00:00:00", "2018-06-30 23:59:59"),
    "streaming":  ("2018-07-01 00:00:00", "2018-09-30 23:59:59"),
}

# Seuils physiques : au-delà, la mesure est considérée comme une erreur de capteur.
MIN_TEMP_KELVIN = 200.0      # -73 °C : jamais observé à Minneapolis (0 K = erreur)
MAX_RAIN_1H_MM = 100.0       # record local < 100 mm/h ; 9831 mm est une erreur

# Colonnes des fichiers CSV de simulation (Personne 4 : schéma de readStream()).
STREAMING_COLUMNS = [
    "date_time", "holiday", "temperature", "rain_1h", "snow_1h", "clouds_all",
    "weather_main", "weather_description", "traffic_volume",
]

STREAMING_SCHEMA = T.StructType([
    T.StructField("date_time", T.TimestampType(), False),
    T.StructField("holiday", T.StringType(), True),
    T.StructField("temperature", T.DoubleType(), True),
    T.StructField("rain_1h", T.DoubleType(), True),
    T.StructField("snow_1h", T.DoubleType(), True),
    T.StructField("clouds_all", T.IntegerType(), True),
    T.StructField("weather_main", T.StringType(), True),
    T.StructField("weather_description", T.StringType(), True),
    T.StructField("traffic_volume", T.IntegerType(), True),
])

COLUMNS_DOC = {
    "date_time": ("timestamp", "Heure de l'observation (heure locale de Minneapolis, sans fuseau)"),
    "date": ("date", "Jour de l'observation"),
    "year": ("int", "Année"),
    "month": ("int", "Mois (1-12)"),
    "day": ("int", "Jour du mois"),
    "hour": ("int", "Heure (0-23)"),
    "day_of_week": ("int", "Jour de la semaine (1 = lundi ... 7 = dimanche)"),
    "day_name": ("string", "Nom du jour en anglais (Monday ... Sunday)"),
    "is_weekend": ("int", "1 si samedi ou dimanche"),
    "holiday": ("string", "Nom du jour férié ('None' sinon), étendu à toute la journée"),
    "is_holiday": ("int", "1 si jour férié"),
    "temperature": ("double", "Température en degrés Celsius"),
    "rain_1h": ("double", "Pluie tombée pendant l'heure (mm)"),
    "snow_1h": ("double", "Neige tombée pendant l'heure (mm)"),
    "clouds_all": ("int", "Couverture nuageuse (%)"),
    "weather_main": ("string", "Catégorie météo (Clear, Clouds, Rain, Snow, ...)"),
    "weather_description": ("string", "Description météo détaillée"),
    "traffic_volume": ("int", "Nombre de véhicules par heure sur l'I-94 ouest (cible)"),
    "periode": ("string", "train / validation / test / streaming"),
}


# --------------------------------------------------------------------------------------
# Session et lecture
# --------------------------------------------------------------------------------------

WINDOWS_HADOOP_HELP = (
    "Sous Windows, Spark a besoin de winutils.exe et hadoop.dll pour lire ou écrire des fichiers "
    "(Parquet, modèle sauvegardé). Placer ces deux fichiers dans C:\\hadoop\\bin (ou définir HADOOP_HOME), "
    "puis redémarrer le terminal. Voir le README, section « Windows »."
)


def configure_windows_hadoop() -> Optional[str]:
    """Sous Windows : trouve winutils.exe + hadoop.dll et prépare l'environnement AVANT le
    démarrage de la JVM (HADOOP_HOME, PATH). Cherche dans %HADOOP_HOME%\\bin puis C:\\hadoop\\bin.
    Retourne le dossier bin trouvé, None hors Windows. Lève RuntimeError si introuvable."""
    if os.name != "nt":
        return None
    candidates = [os.environ.get("HADOOP_HOME"), r"C:\hadoop"]
    for home in filter(None, candidates):
        bin_dir = os.path.join(home, "bin")
        if all(os.path.exists(os.path.join(bin_dir, f)) for f in ("winutils.exe", "hadoop.dll")):
            os.environ["HADOOP_HOME"] = home
            if bin_dir.lower() not in os.environ.get("PATH", "").lower():
                os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")
            return bin_dir
    raise RuntimeError(WINDOWS_HADOOP_HELP)


def create_spark_session(app_name: str = "SmartTraffic", memory: str = "4g") -> SparkSession:
    """SparkSession locale. Le fuseau UTC évite que les changements d'heure (DST)
    créent de fausses heures manquantes ou en double."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
    )
    # Sous Windows : HADOOP_HOME et PATH sont préparés ici et hérités par la JVM.
    # (Ne pas utiliser spark.driver.extraLibraryPath : sous Windows, Spark réécrit alors
    # tout le PATH dans une ligne de commande, qui casse si le PATH contient « (x86) ».)
    configure_windows_hadoop()
    return builder.getOrCreate()


def load_raw_data(spark: SparkSession, path: str) -> DataFrame:
    """Lit le CSV brut (gzip accepté) avec un schéma explicite et convertit date_time."""
    df = spark.read.csv(path, header=True, schema=RAW_SCHEMA)
    return df.withColumn("date_time", F.to_timestamp("date_time", "yyyy-MM-dd HH:mm:ss"))


# --------------------------------------------------------------------------------------
# Diagnostics
# --------------------------------------------------------------------------------------

def count_missing(df: DataFrame) -> Dict[str, int]:
    """Nombre de valeurs nulles (et NaN pour les colonnes numériques) par colonne."""
    exprs = []
    for name, dtype in df.dtypes:
        cond = F.col(name).isNull()
        if dtype in ("double", "float"):
            cond = cond | F.isnan(name)
        exprs.append(F.sum(cond.cast("int")).alias(name))
    return df.select(exprs).first().asDict()


def find_missing_hours(df: DataFrame) -> DataFrame:
    """Retourne les heures absentes entre la première et la dernière observation,
    regroupées en intervalles (gap_start, gap_end, missing_hours)."""
    bounds = df.agg(F.min("date_time").alias("start"), F.max("date_time").alias("end"))
    all_hours = bounds.select(
        F.explode(F.sequence("start", "end", F.expr("INTERVAL 1 HOUR"))).alias("date_time")
    )
    missing = all_hours.join(df.select("date_time").distinct(), "date_time", "left_anti")
    # Regroupement des heures consécutives : ts - rang * 1h est constant dans un même trou.
    w = Window.orderBy("date_time")
    grp = (F.unix_timestamp("date_time") - F.row_number().over(w) * 3600)
    return (
        missing.withColumn("grp", grp)
        .groupBy("grp")
        .agg(F.min("date_time").alias("gap_start"),
             F.max("date_time").alias("gap_end"),
             F.count("*").alias("missing_hours"))
        .drop("grp")
        .orderBy("gap_start")
    )


def iqr_bounds(df: DataFrame, col: str, k: float = 1.5):
    """Bornes de Tukey (Q1 - k*IQR, Q3 + k*IQR)."""
    q1, q3 = df.approxQuantile(col, [0.25, 0.75], 0.0)
    iqr = q3 - q1
    return q1 - k * iqr, q3 + k * iqr


# --------------------------------------------------------------------------------------
# Nettoyage
# --------------------------------------------------------------------------------------

def clean_data(df: DataFrame, verbose: bool = True) -> DataFrame:
    """Nettoyage complet, une ligne par heure.

    1. Suppression des doublons exacts.
    2. Une seule ligne par heure : le dataset contient plusieurs lignes pour la même heure
       quand plusieurs phénomènes météo sont signalés (ex. Rain + Mist). Toutes les mesures
       numériques sont identiques ; on garde la première ligne et on compte les phénomènes.
    3. Jours fériés : la valeur n'est renseignée qu'à minuit -> propagée à toute la journée,
       les valeurs manquantes deviennent 'None'.
    4. Valeurs aberrantes physiques (temp = 0 K, pluie = 9831 mm) -> remplacées par la
       dernière valeur valide (forward fill), puis backward fill si nécessaire.
    5. Conversion de la température en Celsius (colonne `temperature`).
    """
    n0 = df.count()

    # 1. doublons exacts
    df = df.dropDuplicates()
    n1 = df.count()

    # 2. une ligne par heure
    df = df.withColumn("_row_id", F.monotonically_increasing_id())
    w_hour = Window.partitionBy("date_time").orderBy("_row_id")
    df = (
        df.withColumn("_rn", F.row_number().over(w_hour))
        .withColumn("n_weather_records", F.count("*").over(Window.partitionBy("date_time")))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_row_id")
    )
    n2 = df.count()

    # 3. jours fériés étendus à la journée
    df = df.withColumn("date", F.to_date("date_time"))
    day_holiday = (
        df.filter(F.col("holiday").isNotNull() & (F.col("holiday") != "None"))
        .groupBy("date").agg(F.first("holiday").alias("_day_holiday"))
    )
    df = (
        df.join(day_holiday, "date", "left")
        .withColumn("holiday", F.coalesce("_day_holiday", F.lit("None")))
        .withColumn("is_holiday", (F.col("holiday") != "None").cast("int"))
        .drop("_day_holiday")
    )

    # 4. valeurs aberrantes -> null -> forward/backward fill
    n_bad_temp = df.filter(F.col("temp") < MIN_TEMP_KELVIN).count()
    n_bad_rain = df.filter(F.col("rain_1h") > MAX_RAIN_1H_MM).count()
    df = (
        df.withColumn("temp", F.when(F.col("temp") >= MIN_TEMP_KELVIN, F.col("temp")))
        .withColumn("rain_1h", F.when(F.col("rain_1h") <= MAX_RAIN_1H_MM, F.col("rain_1h")))
    )
    w_ffill = Window.orderBy("date_time").rowsBetween(Window.unboundedPreceding, 0)
    w_bfill = Window.orderBy("date_time").rowsBetween(0, Window.unboundedFollowing)
    for c in ["temp", "rain_1h", "snow_1h", "clouds_all"]:
        df = df.withColumn(c, F.coalesce(
            F.col(c),
            F.last(c, ignorenulls=True).over(w_ffill),
            F.first(c, ignorenulls=True).over(w_bfill),
        ))
    for c in ["weather_main", "weather_description"]:
        df = df.withColumn(c, F.coalesce(F.col(c), F.lit("Unknown")))
    df = df.filter(F.col("traffic_volume").isNotNull() & F.col("date_time").isNotNull())

    # 5. Kelvin -> Celsius
    df = df.withColumn("temperature", F.round(F.col("temp") - 273.15, 2)).drop("temp")

    if verbose:
        print(f"Lignes brutes                       : {n0}")
        print(f"Doublons exacts supprimés           : {n0 - n1}")
        print(f"Lignes météo multiples fusionnées   : {n1 - n2}")
        print(f"Températures aberrantes corrigées   : {n_bad_temp}")
        print(f"Pluies aberrantes corrigées         : {n_bad_rain}")
        print(f"Lignes finales (1 ligne / heure)    : {df.count()}")
    return df


def add_time_columns(df: DataFrame) -> DataFrame:
    """Colonnes calendaires pour l'analyse exploratoire et le tableau de bord."""
    return (
        df.withColumn("date", F.to_date("date_time"))
        .withColumn("year", F.year("date_time"))
        .withColumn("month", F.month("date_time"))
        .withColumn("day", F.dayofmonth("date_time"))
        .withColumn("hour", F.hour("date_time"))
        # dayofweek Spark : 1=dimanche..7=samedi -> 1=lundi..7=dimanche
        .withColumn("day_of_week", ((F.dayofweek("date_time") + 5) % 7) + 1)
        .withColumn("day_name", F.date_format("date_time", "EEEE"))
        .withColumn("is_weekend", (F.col("day_of_week") >= 6).cast("int"))
    )


def add_period_column(df: DataFrame) -> DataFrame:
    """Ajoute `periode` selon la division chronologique (train/validation/test/streaming)."""
    expr = None
    for name, (start, end) in PERIODS.items():
        cond = F.col("date_time").between(F.lit(start).cast("timestamp"), F.lit(end).cast("timestamp"))
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
    return df.withColumn("periode", expr.otherwise(F.lit("other")))


FINAL_COLUMNS = list(COLUMNS_DOC.keys())


def select_final_columns(df: DataFrame) -> DataFrame:
    return df.select(*FINAL_COLUMNS).orderBy("date_time")


# --------------------------------------------------------------------------------------
# Stockage
# --------------------------------------------------------------------------------------

def save_parquet(df: DataFrame, path: str, partition_by: Optional[str] = "periode") -> None:
    """Sauvegarde Parquet (écrase), partitionnée par période par défaut."""
    writer = df.repartition(1, partition_by) if partition_by else df.coalesce(1)
    writer = writer.sortWithinPartitions("date_time").write.mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.parquet(path)


def load_parquet(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.parquet(path).orderBy("date_time")


def export_streaming_files(df: DataFrame, csv_path: str, ready_dir: str,
                           rows_per_file: int = 1) -> int:
    """Exporte la période `streaming` :
    - csv_path  : un seul CSV trié chronologiquement (streaming_data.csv) ;
    - ready_dir : petits CSV numérotés (traffic_00001_2018-07-01_00h.csv, ...) que le
                  simulateur de la Personne 4 déposera un par un dans data/streaming/input/.
    Le volume (≈2 200 lignes) est faible : on passe par pandas pour maîtriser les noms
    de fichiers (Spark impose des noms part-xxxx)."""
    pdf = (
        df.filter(F.col("periode") == "streaming")
        .select(*STREAMING_COLUMNS)
        .orderBy("date_time")
        .toPandas()
    )
    pdf["date_time"] = pdf["date_time"].dt.strftime("%Y-%m-%d %H:%M:%S")

    os.makedirs(os.path.dirname(csv_path) or ".", exist_ok=True)
    pdf.to_csv(csv_path, index=False)

    if os.path.isdir(ready_dir):
        shutil.rmtree(ready_dir)
    os.makedirs(ready_dir, exist_ok=True)
    n_files = 0
    for i in range(0, len(pdf), rows_per_file):
        chunk = pdf.iloc[i:i + rows_per_file]
        stamp = chunk["date_time"].iloc[0].replace(" ", "_").replace(":00:00", "h")
        n_files += 1
        chunk.to_csv(os.path.join(ready_dir, f"traffic_{n_files:05d}_{stamp}.csv"), index=False)
    return n_files


def verify_saved_data(spark: SparkSession, parquet_path: str,
                      csv_path: Optional[str] = None, ready_dir: Optional[str] = None) -> Dict:
    """Contrôles qualité sur les fichiers sauvegardés. Lève AssertionError si un contrôle échoue."""
    df = spark.read.parquet(parquet_path)
    report = {"rows": df.count(), "columns": len(df.columns)}

    missing = count_missing(df)
    report["null_values"] = sum(missing.values())
    report["duplicate_hours"] = report["rows"] - df.select("date_time").distinct().count()
    report["rows_per_period"] = {r["periode"]: r["count"] for r in df.groupBy("periode").count().collect()}
    stats = df.agg(F.min("temperature"), F.max("temperature"), F.max("rain_1h"),
                   F.min("traffic_volume"), F.max("traffic_volume")).first()
    report["temperature_range_c"] = (stats[0], stats[1])
    report["max_rain_1h"] = stats[2]
    report["traffic_volume_range"] = (stats[3], stats[4])

    assert report["null_values"] == 0, f"valeurs nulles : {missing}"
    assert report["duplicate_hours"] == 0, "heures en double"
    assert set(FINAL_COLUMNS) <= set(df.columns), "colonnes manquantes"
    assert -50 < stats[0] and stats[1] < 50, "température hors plage"
    assert stats[2] <= MAX_RAIN_1H_MM, "pluie aberrante"
    assert "other" not in report["rows_per_period"], "lignes hors période"
    # chaque période est bien dans ses bornes
    for name, (start, end) in PERIODS.items():
        bad = df.filter((F.col("periode") == name) & ~F.col("date_time").between(start, end)).count()
        assert bad == 0, f"période {name} incohérente"

    if csv_path:
        import pandas as pd
        s = pd.read_csv(csv_path, parse_dates=["date_time"])
        assert list(s.columns) == STREAMING_COLUMNS, "colonnes streaming_data.csv"
        assert s["date_time"].is_monotonic_increasing, "streaming_data.csv non trié"
        assert len(s) == report["rows_per_period"].get("streaming", 0)
        report["streaming_csv_rows"] = len(s)
    if ready_dir:
        files = sorted(f for f in os.listdir(ready_dir) if f.endswith(".csv"))
        report["ready_files"] = len(files)
        if csv_path:
            import pandas as pd
            total = sum(len(pd.read_csv(os.path.join(ready_dir, f))) for f in files)
            assert total == report["streaming_csv_rows"], "ready/ incomplet"
            first = pd.read_csv(os.path.join(ready_dir, files[0]))["date_time"].iloc[0]
            assert first == s["date_time"].iloc[0].strftime("%Y-%m-%d %H:%M:%S"), "ordre ready/"
    return report


# --------------------------------------------------------------------------------------
# Pipeline complet
# --------------------------------------------------------------------------------------

def run_pipeline(spark: SparkSession, raw_path: str, out_root: str) -> Dict:
    """Exécute toute la préparation. `out_root` = racine du projet (ou /kaggle/working)."""
    parquet_path = os.path.join(out_root, "data", "processed", "cleaned_traffic.parquet")
    csv_path = os.path.join(out_root, "data", "streaming", "streaming_data.csv")
    ready_dir = os.path.join(out_root, "data", "streaming", "ready")

    raw = load_raw_data(spark, raw_path)
    clean = select_final_columns(add_period_column(add_time_columns(clean_data(raw)))).cache()
    save_parquet(clean, parquet_path)
    n_files = export_streaming_files(clean, csv_path, ready_dir)
    report = verify_saved_data(spark, parquet_path, csv_path, ready_dir)
    report["ready_files_written"] = n_files
    return report


if __name__ == "__main__":
    import argparse
    import json

    p = argparse.ArgumentParser(description="SmartTraffic - préparation des données")
    p.add_argument("--raw", default="data/raw/Metro_Interstate_Traffic_Volume.csv.gz")
    p.add_argument("--out", default=".")
    a = p.parse_args()
    s = create_spark_session()
    print(json.dumps(run_pipeline(s, a.raw, a.out), indent=2, default=str))
    s.stop()
