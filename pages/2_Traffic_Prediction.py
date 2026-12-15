"""
SmartTraffic - Page 2 : Traffic Prediction (Personne 2).
Sources : Parquet (historique), models/best_model/ (Spark ML), results/*.csv
"""

import os
import sys

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))
from ui import COLORS, PATHS, file_exists, load_traffic, setup_page, style_fig  # noqa: E402

setup_page("Traffic Prediction", "🔮")
st.title("🔮 Prédiction du trafic de l'heure suivante")
st.caption("À partir d'une observation à l'heure *t* et de son historique, le meilleur pipeline Spark ML "
           "prédit le nombre de véhicules à *t + 1 h*.")

missing = [k for k in ("metrics", "predictions") if not file_exists(k)]
if missing:
    st.error("Résultats introuvables : exécuter `notebooks/02_Traffic_Prediction.ipynb` "
             f"(fichiers manquants : {', '.join(missing)}).")
    st.stop()


@st.cache_data
def load_results():
    metrics = pd.read_csv(PATHS["metrics"])
    preds = pd.read_csv(PATHS["predictions"], parse_dates=["date_time", "observation_time"])
    imp = pd.read_csv(PATHS["feature_importance"]) if file_exists("feature_importance") else None
    return metrics, preds, imp


@st.cache_resource(show_spinner="Démarrage de Spark et chargement du modèle…")
def load_spark_model():
    from preprocessing import create_spark_session
    from prediction import load_model
    spark = create_spark_session("SmartTraffic-App", memory="2g")
    spark.sparkContext.setLogLevel("ERROR")
    return spark, load_model(PATHS["best_model"])


metrics, preds, importance = load_results()
best = metrics[metrics.is_best].iloc[0]
BEST = best["model"]

# --------------------------------------------------------------------------------------
# 1. Formulaire de prédiction
# --------------------------------------------------------------------------------------
st.subheader("1 · Simuler une prédiction")
data = load_traffic()
usable = data[data.periode.isin(["validation", "test", "streaming"])]

with st.form("predict"):
    a, b, c = st.columns([2, 1, 2])
    day = a.date_input("Date de l'observation (t)", pd.Timestamp("2018-03-06").date(),
                       min_value=usable.date.min().date(), max_value=usable.date.max().date(), format="DD/MM/YYYY")
    hour = b.selectbox("Heure (t)", list(range(24)), index=7, format_func=lambda h: f"{h:02d}:00")
    ts = pd.Timestamp(day) + pd.Timedelta(hours=hour)
    obs = data[data.date_time == ts]

    if obs.empty:
        c.warning("Aucune observation à cette heure (heure absente du dataset).")
        obs_row = None
    else:
        obs_row = obs.iloc[0]
        c.markdown(f"**Observation réelle** : {int(obs_row.traffic_volume):,} véh/h · {obs_row.weather_main} · "
                   f"{obs_row.temperature:.1f} °C · {obs_row.day_name}".replace(",", " "))

    st.markdown("**Conditions météorologiques** (modifiables pour simuler un scénario)")
    w = st.columns(5)
    weathers = sorted(data.weather_main.unique())
    wm = w[0].selectbox("Météo", weathers, index=weathers.index(obs_row.weather_main) if obs_row is not None else 0)
    temp = w[1].slider("Température (°C)", -35.0, 40.0, float(obs_row.temperature) if obs_row is not None else 10.0, 0.5)
    rain = w[2].number_input("Pluie (mm/h)", 0.0, 60.0, float(obs_row.rain_1h) if obs_row is not None else 0.0, 0.5)
    snow = w[3].number_input("Neige (mm/h)", 0.0, 5.0, float(obs_row.snow_1h) if obs_row is not None else 0.0, 0.1)
    clouds = w[4].slider("Nuages (%)", 0, 100, int(obs_row.clouds_all) if obs_row is not None else 40)
    submitted = st.form_submit_button("🚗 Predict Traffic", type="primary", disabled=obs_row is None)

if submitted and obs_row is not None:
    history = data[(data.date_time <= ts) & (data.date_time > ts - pd.Timedelta(hours=200))]
    overrides = {"weather_main": wm, "temperature": temp, "rain_1h": rain, "snow_1h": snow, "clouds_all": clouds}
    try:
        from prediction import predict_next_hour
        spark, model = load_spark_model()
        with st.spinner("Calcul des variables historiques et prédiction…"):
            res = predict_next_hour(spark, model, history, overrides)
            base = predict_next_hour(spark, model, history) if any(
                overrides[k] != obs_row[k] for k in overrides) else res
    except ValueError as e:
        st.error(f"Prédiction impossible : {e} (l'historique de cette date contient des heures manquantes).")
    except Exception as e:  # Java absent, Windows sans winutils, modèle manquant...
        msg = str(e)
        if "NativeIO$Windows" in msg or "HADOOP_HOME" in msg or "winutils" in msg:
            from preprocessing import WINDOWS_HADOOP_HELP
            st.error(f"**Configuration Windows manquante.** {WINDOWS_HADOOP_HELP}")
            st.info("Le reste de la page fonctionne sans Spark : seules les prédictions à la demande en ont besoin.")
        elif "JAVA_HOME" in msg or "Java gateway" in msg or "JAVA_GATEWAY_EXITED" in msg:
            java_home = os.environ.get("JAVA_HOME") or "(non défini)"
            st.error("**Spark n'a pas pu démarrer Java.** La cause exacte est affichée dans le terminal où "
                     "`streamlit run app.py` a été lancé (lignes juste avant l'erreur). "
                     f"Vérifier aussi `JAVA_HOME` = `{java_home}` : il doit pointer vers Java 17 ou 21 "
                     "(dossier qui contient `bin\\java.exe`), ou ne pas être défini.")
        else:
            st.error(f"Erreur Spark / modèle : {msg.splitlines()[0][:500]}")
        with st.expander("Détail technique"):
            st.code(msg[:5000])
    else:
        target_time = res["prediction_time"]
        actual = data.loc[data.date_time == pd.Timestamp(target_time), "traffic_volume"]
        k = st.columns(4)
        k[0].metric(f"Prédiction pour {pd.Timestamp(target_time):%d/%m %H:%M}",
                    f"{res['predicted_volume']:,.0f} véh/h".replace(",", " "),
                    f"{res['predicted_volume'] - base['predicted_volume']:+.0f} vs météo réelle" if base is not res else None)
        if not actual.empty:
            err = res["predicted_volume"] - actual.iloc[0]
            k[1].metric("Volume réel observé", f"{actual.iloc[0]:,} véh/h".replace(",", " "),
                        f"erreur {err:+.0f}", delta_color="inverse")
        k[2].metric("Volume à t (actuel)", f"{res['traffic_volume']:,.0f}".replace(",", " "))
        k[3].metric("Même heure, semaine passée", f"{res['lag_167']:,.0f}".replace(",", " "))

        h = history.tail(36)
        fig = go.Figure()
        fig.add_scatter(x=h.date_time, y=h.traffic_volume, name="historique", mode="lines+markers",
                        line=dict(color=COLORS["actual"]))
        fig.add_scatter(x=[ts, target_time], y=[res["traffic_volume"], res["predicted_volume"]], name="prédiction",
                        mode="lines+markers", line=dict(color=COLORS["predicted"], dash="dash"), marker=dict(size=10))
        if not actual.empty:
            fig.add_scatter(x=[target_time], y=[actual.iloc[0]], name="réel t+1", mode="markers",
                            marker=dict(color=COLORS["secondary"], size=12, symbol="diamond"))
        st.plotly_chart(style_fig(fig, "36 dernières heures et prédiction H+1", 360), use_container_width=True)

# --------------------------------------------------------------------------------------
# 2. Performances des modèles
# --------------------------------------------------------------------------------------
st.subheader("2 · Performances des modèles (test : janvier – juin 2018)")
k = st.columns(4)
k[0].metric("Meilleur modèle", BEST)
k[1].metric("MAE", f"{best.test_mae:.0f} véh/h")
k[2].metric("RMSE", f"{best.test_rmse:.0f} véh/h")
k[3].metric("R²", f"{best.test_r2:.3f}")

table = metrics[["model", "val_mae", "val_rmse", "val_r2", "test_mae", "test_rmse", "test_r2"]].copy()
table.columns = ["Modèle", "MAE val.", "RMSE val.", "R² val.", "MAE test", "RMSE test", "R² test"]
st.dataframe(table.style.format({c: "{:.0f}" for c in table.columns if "MAE" in c or "RMSE" in c}
                                | {c: "{:.3f}" for c in table.columns if "R²" in c})
             .highlight_min(subset=["MAE test", "RMSE test"], color="#DBEAFE"),
             use_container_width=True, hide_index=True)
with st.expander("Hyperparamètres retenus"):
    st.dataframe(metrics[["model", "params"]], use_container_width=True, hide_index=True)
    if file_exists("hyperparameters"):
        st.markdown("Toutes les combinaisons testées (score sur la validation 2017) :")
        st.dataframe(pd.read_csv(PATHS["hyperparameters"]).round(3), use_container_width=True, hide_index=True)

fig = px.bar(metrics.melt(id_vars="model", value_vars=["test_mae", "test_rmse"]).replace(
    {"test_mae": "MAE", "test_rmse": "RMSE"}), x="value", y="model", color="variable", barmode="group",
    orientation="h", text_auto=".0f", labels={"value": "Véhicules / heure", "model": "", "variable": ""})
st.plotly_chart(style_fig(fig, "Comparaison des erreurs (plus bas = meilleur)", 380), use_container_width=True)

# --------------------------------------------------------------------------------------
# 3. Réel vs prédit
# --------------------------------------------------------------------------------------
st.subheader("3 · Valeurs réelles et prédites")
pmin, pmax = preds.date_time.min().date(), preds.date_time.max().date()
rng = st.slider("Période affichée", pmin, pmax, (pd.Timestamp("2018-03-05").date(), pd.Timestamp("2018-03-12").date()),
                format="DD/MM/YY")
sub = preds[preds.date_time.dt.date.between(*rng)]
fig = go.Figure()
fig.add_scatter(x=sub.date_time, y=sub.actual_volume, name="réel", line=dict(color=COLORS["actual"], width=2))
fig.add_scatter(x=sub.date_time, y=sub.predicted_volume, name=f"prédit ({BEST})",
                line=dict(color=COLORS["predicted"], dash="dash"))
st.plotly_chart(style_fig(fig, None, 380), use_container_width=True)

# --------------------------------------------------------------------------------------
# 4. Importance des variables et erreurs
# --------------------------------------------------------------------------------------
a, b = st.columns(2)
with a:
    st.subheader("4 · Importance des variables")
    if importance is not None:
        m = st.radio("Modèle", sorted(importance.model.unique()), horizontal=True,
                     index=sorted(importance.model.unique()).index(BEST) if BEST in importance.model.values else 0)
        imp = importance[importance.model == m].nlargest(12, "importance").sort_values("importance")
        fig = px.bar(imp, x="importance", y="feature", orientation="h", labels={"feature": "", "importance": "Importance"},
                     color_discrete_sequence=[COLORS["accent"]])
        st.plotly_chart(style_fig(fig, None, 420), use_container_width=True)
    else:
        st.info("feature_importance.csv absent.")
with b:
    st.subheader("5 · Erreurs de prédiction")
    view = st.radio("Vue", ["Distribution", "Par heure", "Par jour"], horizontal=True)
    err = preds.assign(error=preds.predicted_volume - preds.actual_volume,
                       jour=preds.date_time.dt.day_name())
    if view == "Distribution":
        fig = px.histogram(err, x="error", nbins=80, labels={"error": "prédit − réel (véh/h)"},
                           color_discrete_sequence=[COLORS["primary"]])
        fig.add_vline(0, line_dash="dash", line_color="red")
    elif view == "Par heure":
        g = err.groupby(err.date_time.dt.hour).absolute_error.mean().reset_index()
        fig = px.bar(g, x="date_time", y="absolute_error", labels={"date_time": "Heure ciblée", "absolute_error": "MAE"},
                     color_discrete_sequence=[COLORS["secondary"]])
    else:
        order = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
        g = err.groupby("jour").absolute_error.mean().reindex(order).reset_index()
        fig = px.bar(g, x="jour", y="absolute_error", labels={"jour": "", "absolute_error": "MAE"},
                     color_discrete_sequence=[COLORS["secondary"]])
    st.plotly_chart(style_fig(fig, None, 420), use_container_width=True)

st.markdown("**Plus grosses erreurs du test**")
st.dataframe(preds.nlargest(10, "absolute_error")[["date_time", "actual_volume", "predicted_volume", "absolute_error",
                                                   "is_holiday", "weather_main"]],
             use_container_width=True, hide_index=True)
