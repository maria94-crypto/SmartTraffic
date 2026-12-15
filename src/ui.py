"""
SmartTraffic - éléments d'interface communs aux 4 pages Streamlit (Personne 1).

Chaque page commence par :
    from ui import setup_page
    setup_page("Titre de la page", "🚦")

et utilise les constantes COLORS / RISK_COLORS / PLOTLY_LAYOUT pour garder une
cohérence graphique entre les pages.
"""

from __future__ import annotations

import os

import pandas as pd
import streamlit as st

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PATHS = {
    "parquet": os.path.join(ROOT, "data", "processed", "cleaned_traffic.parquet"),
    "streaming_csv": os.path.join(ROOT, "data", "streaming", "streaming_data.csv"),
    "ready": os.path.join(ROOT, "data", "streaming", "ready"),
    "best_model": os.path.join(ROOT, "models", "best_model"),
    "predictions": os.path.join(ROOT, "results", "predictions.csv"),
    "metrics": os.path.join(ROOT, "results", "metrics.csv"),
    "feature_importance": os.path.join(ROOT, "results", "feature_importance.csv"),
    "hyperparameters": os.path.join(ROOT, "results", "hyperparameter_search.csv"),
    "congestion": os.path.join(ROOT, "results", "congestion_results.csv"),
    "thresholds": os.path.join(ROOT, "models", "thresholds.json"),
    "database": os.path.join(ROOT, "database", "traffic.db"),
}

# Palette commune
COLORS = {
    "primary": "#2563EB",     # bleu
    "secondary": "#F97316",   # orange
    "accent": "#14B8A6",      # turquoise
    "muted": "#64748B",       # gris
    "weekday": "#2563EB",
    "weekend": "#F97316",
    "actual": "#0F172A",
    "predicted": "#2563EB",
}
SEQUENCE = ["#2563EB", "#F97316", "#14B8A6", "#A855F7", "#EF4444", "#EAB308", "#64748B"]
HEATMAP_SCALE = "YlOrRd"

# Niveaux de risque (utilisés par les pages 3 et 4)
RISK_COLORS = {
    "Niveau 1": "#22C55E",   # 🟢 faible
    "Niveau 2": "#EAB308",   # 🟡 modéré
    "Niveau 3": "#F97316",   # 🟠 élevé
    "Niveau 4": "#EF4444",   # 🔴 très élevé
}

DAYS_EN = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
DAYS_FR = ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]
MONTHS_FR = ["Janv.", "Févr.", "Mars", "Avr.", "Mai", "Juin", "Juil.", "Août", "Sept.", "Oct.", "Nov.", "Déc."]

PLOTLY_LAYOUT = dict(
    template="plotly_white",
    colorway=SEQUENCE,
    font=dict(family="Inter, Segoe UI, sans-serif", size=13, color="#0F172A"),
    margin=dict(l=10, r=10, t=50, b=10),
    hoverlabel=dict(bgcolor="white"),
    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1, title=None),
)

_CSS = """
<style>
.block-container {padding-top: 2rem; padding-bottom: 2rem;}
h1, h2, h3 {letter-spacing: -0.01em;}
div[data-testid="stMetric"] {
    background: #F8FAFC; border: 1px solid #E2E8F0; border-radius: 12px;
    padding: 14px 16px; border-left: 4px solid #2563EB;
}
div[data-testid="stMetricLabel"] p {color: #475569; font-weight: 600;}
.st-card {
    background: #F8FAFC; border: 1px solid #E2E8F0; border-radius: 14px;
    padding: 18px 20px; height: 100%;
}
.st-card h4 {margin: 0 0 6px 0;}
.st-card p {color: #475569; margin: 0; font-size: 0.95rem;}
.hero {
    background: linear-gradient(120deg, #1E3A8A 0%, #2563EB 55%, #14B8A6 100%);
    color: white; border-radius: 18px; padding: 28px 32px; margin-bottom: 1.2rem;
}
.hero h1 {color: white; margin: 0 0 6px 0; font-size: 2.2rem;}
.hero p {color: #E0E7FF; margin: 0; font-size: 1.05rem;}
</style>
"""


def setup_page(title: str, icon: str = "🚦", layout: str = "wide") -> None:
    """À appeler en premier dans chaque page."""
    st.set_page_config(page_title=f"{title} · SmartTraffic", page_icon=icon, layout=layout)
    st.markdown(_CSS, unsafe_allow_html=True)
    with st.sidebar:
        st.markdown("### 🚦 SmartTraffic")
        st.caption("Prédiction du trafic urbain et détection de la congestion — I‑94, Minneapolis")


def style_fig(fig, title: str | None = None, height: int = 420):
    """Applique le style commun à une figure Plotly."""
    fig.update_layout(**PLOTLY_LAYOUT, height=height)
    if title:
        fig.update_layout(title=dict(text=title, x=0, xanchor="left", font=dict(size=16)))
    return fig


def card(title: str, text: str, icon: str = "") -> None:
    st.markdown(f'<div class="st-card"><h4>{icon} {title}</h4><p>{text}</p></div>', unsafe_allow_html=True)


@st.cache_data(show_spinner="Chargement des données Parquet…")
def load_traffic() -> pd.DataFrame:
    """Charge cleaned_traffic.parquet (partitionné par période) dans pandas."""
    df = pd.read_parquet(PATHS["parquet"])
    df["periode"] = df["periode"].astype(str)
    df["date_time"] = pd.to_datetime(df["date_time"])
    df["date"] = pd.to_datetime(df["date"])
    return df.sort_values("date_time").reset_index(drop=True)


def file_exists(key: str) -> bool:
    return os.path.exists(PATHS[key])
