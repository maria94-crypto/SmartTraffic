"""
SmartTraffic - Page 1 : Data Analysis (Personne 1).
Source : data/processed/cleaned_traffic.parquet
"""

import os
import sys

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))
from ui import (COLORS, DAYS_EN, DAYS_FR, HEATMAP_SCALE, MONTHS_FR, PATHS,  # noqa: E402
                file_exists, load_traffic, setup_page, style_fig)

setup_page("Data Analysis", "📊")
st.title("📊 Analyse des données de trafic")

if not file_exists("parquet"):
    st.error("Fichier Parquet introuvable. Lancer `python src/preprocessing.py` depuis la racine du projet.")
    st.stop()

data = load_traffic()
DAY_MAP = dict(zip(DAYS_EN, DAYS_FR))

# --------------------------------------------------------------------------------------
# Filtres
# --------------------------------------------------------------------------------------
with st.sidebar:
    st.header("Filtres")
    dmin, dmax = data.date.min().date(), data.date.max().date()
    dates = st.date_input("Période", (dmin, dmax), min_value=dmin, max_value=dmax, format="DD/MM/YYYY")
    weathers = sorted(data.weather_main.unique())
    sel_weather = st.multiselect("Météo", weathers, default=weathers)
    sel_days = st.multiselect("Jours", DAYS_FR, default=DAYS_FR)
    periods = ["train", "validation", "test", "streaming"]
    sel_periods = st.multiselect("Ensemble (division chronologique)", periods, default=periods)
    hours = st.slider("Heures", 0, 23, (0, 23))
    holidays = st.radio("Jours fériés", ["Tous", "Exclure", "Uniquement"], horizontal=True)

start, end = (dates if isinstance(dates, tuple) and len(dates) == 2 else (dmin, dmax))
mask = (
    data.date.between(pd.Timestamp(start), pd.Timestamp(end))
    & data.weather_main.isin(sel_weather)
    & data.day_name.map(DAY_MAP).isin(sel_days)
    & data.periode.isin(sel_periods)
    & data.hour.between(*hours)
)
if holidays == "Exclure":
    mask &= data.is_holiday == 0
elif holidays == "Uniquement":
    mask &= data.is_holiday == 1
df = data[mask].copy()
df["jour"] = pd.Categorical(df.day_name.map(DAY_MAP), DAYS_FR, ordered=True)
df["type_jour"] = df.is_weekend.map({0: "Semaine", 1: "Week-end"})

if df.empty:
    st.warning("Aucune observation ne correspond aux filtres.")
    st.stop()

# --------------------------------------------------------------------------------------
# Statistiques générales
# --------------------------------------------------------------------------------------
st.subheader("Vue d'ensemble")
c = st.columns(4)
c[0].metric(f"Lignes filtrées (sur {len(data):,})".replace(",", " "), f"{len(df):,}".replace(",", " "))
c[1].metric("Colonnes", data.shape[1])
c[2].metric("Valeurs manquantes", int(df.isna().sum().sum()))
span = int((data.date_time.max() - data.date_time.min()).total_seconds() // 3600) + 1
c[3].metric(f"Heures absentes ({100 * (span - len(data)) / span:.1f} %)", f"{span - len(data):,}".replace(",", " "))

st.markdown("**Indicateurs du volume de trafic (véhicules / heure)**")
v = df.traffic_volume
c = st.columns(6)
for col, (lab, val) in zip(c, [("Moyenne", v.mean()), ("Médiane", v.median()), ("Écart-type", v.std()),
                               ("Minimum", v.min()), ("Q90", v.quantile(.9)), ("Maximum", v.max())]):
    col.metric(lab, f"{val:,.0f}".replace(",", " "))

with st.expander("Aperçu du dataset", expanded=False):
    st.dataframe(df.drop(columns=["jour", "type_jour"]).head(200), use_container_width=True, hide_index=True)
    st.dataframe(df[["traffic_volume", "temperature", "rain_1h", "snow_1h", "clouds_all"]].describe().T.round(2),
                 use_container_width=True)

# --------------------------------------------------------------------------------------
# Visualisations
# --------------------------------------------------------------------------------------
tabs = st.tabs(["⏰ Par heure", "📅 Jours et mois", "🗓️ Semaine vs week-end", "🔥 Heures de pointe",
                "🌦️ Météo", "📈 Évolution"])

with tabs[0]:
    h = df.groupby(["hour", "type_jour"], as_index=False).traffic_volume.mean()
    fig = px.line(h, x="hour", y="traffic_volume", color="type_jour", markers=True,
                  color_discrete_map={"Semaine": COLORS["weekday"], "Week-end": COLORS["weekend"]},
                  labels={"hour": "Heure", "traffic_volume": "Véhicules / heure"})
    fig.update_xaxes(dtick=1)
    st.plotly_chart(style_fig(fig, "Trafic moyen par heure"), use_container_width=True)
    overall = df.groupby("hour").traffic_volume.mean()
    st.caption(f"Heure la plus chargée : **{overall.idxmax()} h** ({overall.max():,.0f} véh/h) · "
               f"la plus calme : **{overall.idxmin()} h** ({overall.min():,.0f} véh/h).".replace(",", " "))

with tabs[1]:
    a, b = st.columns(2)
    d = df.groupby("jour", observed=True, as_index=False).traffic_volume.mean()
    fig = px.bar(d, x="jour", y="traffic_volume", labels={"jour": "", "traffic_volume": "Véhicules / heure"},
                 color_discrete_sequence=[COLORS["primary"]], text_auto=".0f")
    a.plotly_chart(style_fig(fig, "Volume moyen par jour"), use_container_width=True)
    m = df.groupby("month", as_index=False).traffic_volume.mean()
    m["mois"] = m.month.map(lambda x: MONTHS_FR[x - 1])
    fig = px.bar(m, x="mois", y="traffic_volume", labels={"mois": "", "traffic_volume": "Véhicules / heure"},
                 color_discrete_sequence=[COLORS["accent"]], text_auto=".0f")
    b.plotly_chart(style_fig(fig, "Volume moyen par mois"), use_container_width=True)

with tabs[2]:
    a, b = st.columns([2, 1])
    fig = px.box(df, x="type_jour", y="traffic_volume", color="type_jour", points=False,
                 color_discrete_map={"Semaine": COLORS["weekday"], "Week-end": COLORS["weekend"]},
                 labels={"type_jour": "", "traffic_volume": "Véhicules / heure"})
    fig.update_layout(showlegend=False)
    a.plotly_chart(style_fig(fig, "Distribution : semaine vs week-end"), use_container_width=True)
    s = df.groupby("type_jour").traffic_volume.agg(["count", "mean", "median", "max"]).round(0)
    s.columns = ["Heures", "Moyenne", "Médiane", "Maximum"]
    b.markdown("**Comparaison**")
    b.dataframe(s, use_container_width=True)
    if {"Semaine", "Week-end"} <= set(s.index):
        diff = 100 * (s.loc["Week-end", "Moyenne"] / s.loc["Semaine", "Moyenne"] - 1)
        b.metric("Écart du week-end", f"{diff:+.0f} %")

with tabs[3]:
    heat = df.pivot_table(index="jour", columns="hour", values="traffic_volume", aggfunc="mean", observed=True)
    fig = px.imshow(heat, color_continuous_scale=HEATMAP_SCALE, aspect="auto",
                    labels=dict(x="Heure", y="", color="Véh/h"))
    fig.update_xaxes(dtick=1)
    st.plotly_chart(style_fig(fig, "Heatmap des heures de pointe (volume moyen)", height=380), use_container_width=True)

with tabs[4]:
    only_day = st.toggle("Comparer à heure égale (jours ouvrés, 6 h – 18 h)", value=True,
                         help="Sans ce filtre, les écarts reflètent surtout l'heure à laquelle chaque météo survient "
                              "(ex. le brouillard est fréquent la nuit).")
    w = df[(df.hour.between(6, 18)) & (df.is_weekend == 0)] if only_day else df
    a, b = st.columns(2)
    g = w.groupby("weather_main").traffic_volume.agg(["mean", "count"]).reset_index().sort_values("mean")
    fig = px.bar(g, x="mean", y="weather_main", orientation="h", text_auto=".0f", hover_data=["count"],
                 labels={"mean": "Véhicules / heure", "weather_main": ""}, color_discrete_sequence=[COLORS["primary"]])
    a.plotly_chart(style_fig(fig, "Volume moyen par condition météo"), use_container_width=True)
    t = w.assign(temp_bin=pd.cut(w.temperature, bins=list(range(-30, 41, 5))))
    t = t.groupby("temp_bin", observed=True).traffic_volume.agg(["mean", "count"]).reset_index()
    t = t[t["count"] >= 30].sort_values("temp_bin")
    t["temp_bin"] = t.temp_bin.map(lambda i: f"{int(i.left)} à {int(i.right)}")
    fig = px.line(t, x="temp_bin", y="mean", markers=True, labels={"temp_bin": "Température (°C)", "mean": "Véhicules / heure"},
                  color_discrete_sequence=[COLORS["secondary"]])
    b.plotly_chart(style_fig(fig, "Volume moyen selon la température"), use_container_width=True)
    wd = w.groupby("weather_description").traffic_volume.agg(["count", "mean"]).round(0).sort_values("count", ascending=False)
    with st.expander("Détail par description météo"):
        st.dataframe(wd.rename(columns={"count": "Heures", "mean": "Moyenne"}), use_container_width=True)

with tabs[5]:
    freq = st.radio("Agrégation", ["Jour", "Semaine", "Mois"], index=1, horizontal=True)
    rule = {"Jour": "D", "Semaine": "W", "Mois": "MS"}[freq]
    ts = df.set_index("date_time").traffic_volume.resample(rule).mean().reset_index()
    fig = px.line(ts, x="date_time", y="traffic_volume", labels={"date_time": "", "traffic_volume": "Véhicules / heure"},
                  color_discrete_sequence=[COLORS["primary"]])
    fig.update_traces(connectgaps=False)
    st.plotly_chart(style_fig(fig, f"Volume moyen par {freq.lower()} (les trous = données absentes)"),
                    use_container_width=True)

# --------------------------------------------------------------------------------------
# Téléchargement
# --------------------------------------------------------------------------------------
st.subheader("Exporter les données filtrées")
export = df.drop(columns=["jour", "type_jour"])
st.download_button("⬇️ Télécharger en CSV", export.to_csv(index=False).encode("utf-8"),
                   file_name="smarttraffic_filtre.csv", mime="text/csv")
st.caption(f"{len(export):,} lignes · source : `{os.path.relpath(PATHS['parquet'])}`".replace(",", " "))
