"""
SmartTraffic - fichier principal : menu de navigation + page d'accueil (Personne 1).

Lancement :  streamlit run app.py
Le menu (st.navigation) liste l'accueil et les pages du dossier pages/ présentes.
"""

import os
import sys

import streamlit as st

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
from ui import PATHS, card, file_exists, load_traffic, setup_page  # noqa: E402

ROOT = os.path.dirname(os.path.abspath(__file__))
PAGES = [
    ("pages/1_Data_Analysis.py", "📊", "Data Analysis",
     "Statistiques, filtres par date / météo / jour, heures de pointe, influence de la météo, export CSV."),
    ("pages/2_Traffic_Prediction.py", "🔮", "Traffic Prediction",
     "Prédiction du volume de l'heure suivante, scénarios météo, comparaison des modèles Spark ML."),
    ("pages/3_Congestion_Detection.py", "🚨", "Congestion Detection",
     "Niveaux de risque par quantiles et K‑Means, seuils, alertes et historique SQLite."),
    ("pages/4_Real_Time_Monitoring.py", "⏱️", "Real-Time Monitoring",
     "Simulation d'un flux toutes les 5 s, prédictions et alertes en continu, latence et débit."),
]


def home():
    setup_page("Accueil", "🚦")

    st.markdown(
        """
    <div class="hero">
      <h1>🚦 SmartTraffic</h1>
      <p>Prédiction du trafic urbain et détection de la congestion en temps réel simulé —
      PySpark · Spark ML · Structured Streaming · Parquet · SQLite · Streamlit</p>
    </div>
    """,
        unsafe_allow_html=True,
    )

    # --------------------------------------------------------------------------------------
    # Projet et objectifs
    # --------------------------------------------------------------------------------------
    left, right = st.columns([3, 2], gap="large")
    with left:
        st.subheader("Le projet")
        st.write(
            "SmartTraffic analyse six ans de comptages horaires de véhicules sur l'autoroute **I‑94 ouest** "
            "(entre Minneapolis et St Paul, Minnesota), enrichis de la météo et des jours fériés. "
            "L'application permet d'explorer les données historiques, de **prédire le volume de l'heure suivante**, "
            "d'estimer un **niveau de risque de congestion** et de suivre un **flux de données simulé en temps réel**."
        )
        st.markdown(
            """
    **Objectifs**
    1. Nettoyer et analyser les données avec PySpark, puis les stocker au format Parquet.
    2. Prédire le trafic de l'heure suivante avec Spark ML (régression linéaire, Random Forest, GBT).
    3. Définir des niveaux de congestion (quantiles et K‑Means) et générer des alertes.
    4. Traiter en continu des observations simulées avec Spark Structured Streaming et SQLite.
    """
        )
    with right:
        st.subheader("Source des données")
        st.info(
            "**Metro Interstate Traffic Volume** — UCI Machine Learning Repository (#492).  \n"
            "Station de comptage MN DoT ATR 301, données météo OpenWeatherMap.  \n"
            "[Voir le dataset](https://archive.ics.uci.edu/dataset/492/metro+interstate+traffic+volume)"
        )
        st.caption(
            "⚠️ Le dataset ne contient ni vitesse ni temps de parcours : on parle de **risque** de congestion, "
            "estimé à partir du volume, et non d'embouteillage confirmé."
        )

    # --------------------------------------------------------------------------------------
    # Indicateurs généraux
    # --------------------------------------------------------------------------------------
    st.subheader("Le dataset en chiffres")
    if file_exists("parquet"):
        df = load_traffic()
        span_hours = int((df.date_time.max() - df.date_time.min()).total_seconds() // 3600) + 1
        weekday = df[df.is_weekend == 0]
        peak_hour = int(weekday.groupby("hour").traffic_volume.mean().idxmax())

        c = st.columns(5)
        c[0].metric("Observations horaires", f"{len(df):,}".replace(",", " "))
        c[1].metric("Période", f"{df.date_time.min():%Y}–{df.date_time.max():%y}", help=f"{df.date_time.min():%d/%m/%Y} → {df.date_time.max():%d/%m/%Y}")
        c[2].metric("Volume moyen /h", f"{df.traffic_volume.mean():,.0f}".replace(",", " "))
        c[3].metric("Pointe en semaine", f"{peak_hour} h")
        c[4].metric("Heures absentes", f"{100 * (1 - len(df) / span_hours):.1f} %")

        c = st.columns(4)
        counts = df.periode.value_counts()
        for col, (name, label) in zip(c, [("train", "Entraînement · 2012‑2016"), ("validation", "Validation · 2017"),
                                          ("test", "Test · janv.–juin 2018"), ("streaming", "Streaming · juil.–sept. 2018")]):
            col.metric(label, f"{counts.get(name, 0):,} h".replace(",", " "))
    else:
        st.warning(f"Données nettoyées introuvables : exécuter d'abord `python src/preprocessing.py` "
                   f"(attendu : `{os.path.relpath(PATHS['parquet'])}`).")

    # --------------------------------------------------------------------------------------
    # Fonctionnalités / navigation
    # --------------------------------------------------------------------------------------
    st.subheader("Fonctionnalités")
    cols = st.columns(4)
    for col, (path, icon, title, text) in zip(cols, PAGES):
        with col:
            card(title, text, icon)
            if os.path.exists(os.path.join(ROOT, path)):
                st.page_link(path, label=f"Ouvrir {title}", icon="➡️")
            else:
                st.caption("Page en cours de développement")

    st.subheader("Architecture")
    st.markdown(
        """
    | Étape | Technologie | Sortie |
    |---|---|---|
    | Préparation et EDA | PySpark, Spark SQL | `data/processed/cleaned_traffic.parquet` |
    | Prédiction | Spark ML | `models/best_model/`, `results/predictions.csv` |
    | Congestion | Spark ML (K‑Means), quantiles | `models/thresholds.json`, `results/congestion_results.csv` |
    | Temps réel simulé | Spark Structured Streaming | `database/traffic.db` (SQLite) |
    | Visualisation | Streamlit, Plotly | cette application |
    """
    )
    st.caption("Projet Big Data — équipe de 4 personnes · données © UCI / MN DoT / OpenWeatherMap (CC BY 4.0)")


# --------------------------------------------------------------------------------------
# Menu de navigation
# --------------------------------------------------------------------------------------
nav = [st.Page(home, title="Accueil", icon="🏠", default=True)]
nav += [st.Page(path, title=title, icon=icon) for path, icon, title, _ in PAGES
        if os.path.exists(os.path.join(ROOT, path))]
st.navigation(nav).run()
