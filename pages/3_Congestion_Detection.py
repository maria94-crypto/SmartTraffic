
"""
SmartTraffic - Page 3 : Congestion Detection (Personne 3).
Sources : congestion_results.csv, thresholds.json, SQLite.
"""

import os
import sys

import pandas as pd
import plotly.express as px
import streamlit as st

# Accès au dossier src
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from ui import COLORS, PATHS, RISK_COLORS, file_exists, setup_page, style_fig
from congestion import detect_congestion, generate_alert
from database import (
    create_database,
    insert_traffic,
    insert_alert,
    get_latest_traffic,
    get_alerts
)

# Configuration de la page
setup_page("Congestion Detection", "🚦")

st.title("🚦 Détection de la congestion")
st.caption(
    "Analyse des niveaux de congestion, identification des périodes à risque "
    "et génération des alertes."
)

# Vérifier les résultats
if not file_exists("congestion"):
    st.error("Fichier congestion_results.csv introuvable. Exécuter le notebook 03.")
    st.stop()

# Charger les résultats
@st.cache_data
def load_congestion():
    df = pd.read_csv(PATHS["congestion"], parse_dates=["date_time"])
    return df

df = load_congestion()

# Couleurs des niveaux
LEVEL_COLORS = {
    "Low": RISK_COLORS["Niveau 1"],
    "Moderate": RISK_COLORS["Niveau 2"],
    "High": RISK_COLORS["Niveau 3"],
    "Very High": RISK_COLORS["Niveau 4"]
}

# --------------------------------------------------
# 1. Statistiques générales
# --------------------------------------------------

st.subheader("1 · Statistiques de congestion")

counts = df["threshold_level"].value_counts()

total = len(df)
high_count = counts.get("High", 0) + counts.get("Very High", 0)
risk_percentage = high_count / total * 100 if total else 0

c1, c2, c3, c4 = st.columns(4)

c1.metric("Total observations", f"{total:,}".replace(",", " "))
c2.metric("Congestion faible", f"{counts.get('Low', 0):,}".replace(",", " "))
c3.metric("Congestion élevée", f"{high_count:,}".replace(",", " "))
c4.metric("Périodes à risque", f"{risk_percentage:.1f}%")

# --------------------------------------------------
# 2. Distribution des niveaux
# --------------------------------------------------

st.subheader("2 · Distribution des niveaux de congestion")

distribution = (
    df["threshold_level"]
    .value_counts()
    .reindex(["Low", "Moderate", "High", "Very High"], fill_value=0)
    .rename_axis("Congestion")
    .reset_index(name="Observations")
)

fig = px.bar(
    distribution,
    x="Congestion",
    y="Observations",
    color="Congestion",
    color_discrete_map=LEVEL_COLORS,
    category_orders={
        "Congestion": ["Low", "Moderate", "High", "Very High"]
    },
    text_auto=True
)

st.plotly_chart(
    style_fig(fig, "Distribution des niveaux de congestion", 380),
    use_container_width=True
)

# --------------------------------------------------
# 3. Identification des heures à risque
# --------------------------------------------------

st.subheader("3 · Identification des périodes à risque")

risk_data = df[df["threshold_level"].isin(["High", "Very High"])]

risk_hours = (
    risk_data.groupby("hour")
    .size()
    .reindex(range(24), fill_value=0)
    .rename("Observations")
    .reset_index()
)

fig = px.bar(
    risk_hours,
    x="hour",
    y="Observations",
    labels={"hour": "Heure", "Observations": "Nombre d'observations"},
    color_discrete_sequence=[COLORS["secondary"]]
)

st.plotly_chart(
    style_fig(fig, "Congestion élevée par heure", 380),
    use_container_width=True
)

# --------------------------------------------------
# 4. Comparaison Thresholds et K-Means
# --------------------------------------------------

st.subheader("4 · Comparaison des méthodes")

comparison = pd.crosstab(
    df["threshold_level"],
    df["kmeans_level"]
)

fig = px.imshow(
    comparison,
    text_auto=True,
    aspect="auto",
    color_continuous_scale="Blues",
    labels=dict(x="K-Means", y="Thresholds", color="Observations")
)

st.plotly_chart(
    style_fig(fig, "Thresholds vs K-Means", 420),
    use_container_width=True
)

agreement = (
    df["threshold_level"] == df["kmeans_level"]
).mean() * 100

st.metric("Accord entre les deux méthodes", f"{agreement:.1f}%")

# --------------------------------------------------
# 5. Génération d'une alerte
# --------------------------------------------------

st.subheader("5 · Génération d'une alerte de congestion")

create_database()

with st.form("congestion_alert_form"):
    volume = st.number_input(
        "Volume du trafic (véhicules/heure)",
        min_value=0,
        max_value=100000,
        value=5500,
        step=100
    )

    date_time = st.text_input(
        "Date et heure",
        value=pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S")
    )

    location = st.text_input(
        "Localisation",
        value="Main Road"
    )

    submitted = st.form_submit_button(
        "🚨 Détecter la congestion et générer une alerte",
        type="primary"
    )

if submitted:
    level = detect_congestion(volume)

    alert = generate_alert(level, date_time, location)

    insert_traffic(date_time, volume, level)

    insert_alert(
        alert["date_time"],
        alert["location"],
        alert["level"],
        alert["message"]
    )

    st.success("Alerte enregistrée avec succès !")

    st.metric("Niveau de congestion", level)
    st.info(alert["message"])

# --------------------------------------------------
# 6. Historique SQLite
# --------------------------------------------------

st.subheader("6 · Historique du trafic et des alertes")

traffic_records = get_latest_traffic(20)

if traffic_records:
    traffic_df = pd.DataFrame(
        traffic_records,
        columns=["ID", "Date", "Volume", "Niveau"]
    )
    st.markdown("**Dernières observations de trafic**")
    st.dataframe(traffic_df, use_container_width=True, hide_index=True)
else:
    st.info("Aucune observation enregistrée.")

alert_records = get_alerts(20)

if alert_records:
    alerts_df = pd.DataFrame(
        alert_records,
        columns=["ID", "Date", "Localisation", "Niveau", "Message"]
    )
    st.markdown("**Historique des alertes**")
    st.dataframe(alerts_df, use_container_width=True, hide_index=True)
else:
    st.info("Aucune alerte enregistrée.")
