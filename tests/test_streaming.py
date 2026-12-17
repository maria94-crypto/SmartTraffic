import sqlite3
import pandas as pd
from pathlib import Path

# Chemins du projet
ROOT = Path(__file__).resolve().parents[1]

DB_PATH = ROOT / "database" / "traffic.db"
INPUT_PATH = ROOT / "data" / "streaming" / "input"
RESULTS_PATH = ROOT / "results"

RESULTS_PATH.mkdir(exist_ok=True)


def test_streaming():

    if not DB_PATH.exists():
        raise FileNotFoundError("Base SQLite introuvable")

    conn = sqlite3.connect(DB_PATH)

    try:
        traffic = pd.read_sql_query(
            "SELECT * FROM live_traffic ORDER BY date_time",
            conn
        )

        stats = pd.read_sql_query(
            "SELECT * FROM stream_stats ORDER BY arrival",
            conn
        )

        alerts = pd.read_sql_query(
            "SELECT * FROM live_alerts",
            conn
        )

    finally:
        conn.close()

    if traffic.empty or stats.empty:
        raise ValueError("Aucune observation disponible")

    # Nombre de fichiers déposés
    csv_count = len(list(INPUT_PATH.glob("traffic_*.csv")))

    # Nombre de messages
    total = len(traffic)
    unique = traffic["date_time"].nunique()

    # Doublons
    duplicates = total - unique

    # Messages en attente
    pending = csv_count - total

    # Taux de traitement
    processing_rate = total / csv_count * 100 if csv_count else 0

    # Vérification des alertes
    expected_alerts = traffic[
        traffic["congestion_level"].isin(["High", "Very High"])
    ]

    # Vérification des prédictions H+1
    observation_time = pd.to_datetime(traffic["date_time"])

    prediction_time = pd.to_datetime(
        traffic["prediction_time"]
    )

    valid_predictions = (
        prediction_time - observation_time
        == pd.Timedelta(hours=1)
    ).sum()

    # Performances
    duration = stats["finished"].max() - stats["arrival"].min()

    throughput = len(stats) / duration if duration > 0 else 0

    # Micro-batches
    batches = stats.groupby("batch_id").size()

    # Résultats
    metrics = {
        "csv_deposes": csv_count,
        "messages_traites": total,
        "observations_uniques": unique,
        "doublons": duplicates,
        "messages_en_attente": pending,
        "taux_traitement_pct": round(processing_rate, 2),
        "alertes_generees": len(alerts),
        "alertes_attendues": len(expected_alerts),
        "predictions_h1_valides": int(valid_predictions),
        "latence_moyenne_s": round(stats["latency"].mean(), 3),
        "latence_min_s": round(stats["latency"].min(), 3),
        "latence_max_s": round(stats["latency"].max(), 3),
        "latence_p95_s": round(
            stats["latency"].quantile(0.95), 3
        ),
        "debit_global_msg_s": round(throughput, 4),
        "temps_calcul_moyen_s": round(
            traffic["processing_time"].mean(), 3
        ),
        "nombre_micro_batches": len(batches),
        "taille_moyenne_lots": round(batches.mean(), 2),
        "taille_max_lots": int(batches.max()),
        "predictions_random_forest": int(
            (stats["method"] == "Random Forest").sum()
        ),
        "predictions_persistance": int(
            (stats["method"] == "Persistance").sum()
        )
    }

    print("\n===== RESULTATS STREAMING =====\n")

    for key, value in metrics.items():
        print(f"{key} : {value}")

    # Sauvegarde automatique
    df_metrics = pd.DataFrame([metrics])

    df_metrics.to_csv(
        RESULTS_PATH / "streaming_metrics.csv",
        index=False
    )

    # Tests de validation
    print("\n===== TESTS DE VALIDATION =====\n")

    assert duplicates == 0, "Doublons détectés"
    print("OK - Absence de doublons")

    assert pending == 0, "Messages non traités"
    print("OK - Tous les fichiers sont traités")

    assert len(stats) == total, "Statistiques incomplètes"
    print("OK - Statistiques complètes")

    assert valid_predictions == total, "Erreur de décalage H+1"
    print("OK - Prédictions à H+1")

    assert set(alerts["traffic_id"]) == set(expected_alerts["id"]), \
        "Incohérence des alertes"

    assert alerts["traffic_id"].is_unique, \
        "Alertes dupliquées"

    print("OK - Cohérence des alertes")

    assert traffic["predicted_volume"].ge(0).all(), \
        "Volume prédit invalide"

    print("OK - Volumes prédits valides")

    print("\nTous les tests sont réussis.")
    print("Résultats sauvegardés dans streaming_metrics.csv")


if __name__ == "__main__":
    test_streaming()