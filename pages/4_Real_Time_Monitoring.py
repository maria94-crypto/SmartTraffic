"""Surveillance du flux simulé. Spark s'exécute dans son propre processus."""
import json
import os
import socket
import subprocess
import sys
from pathlib import Path
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from ui import setup_page, style_fig
import database as db
from simulation import BASE
from congestion import Q75,Q90

setup_page('Real-Time Monitoring','⏱️')
db.create_database()
LOG=BASE/'streaming.log'
STOP=BASE/'stop'
STATE=BASE/'state.json'
levels={'Low':'Faible','Moderate':'Modéré','High':'Élevé','Very High':'Très élevé'}
st.title('Trafic en temps réel simulé')
st.caption('I-94 ouest · Minneapolis   /   1 heure simulée toutes les 5 secondes   /   Actualisation toutes les 5 secondes')

def busy():
    with socket.socket() as sock:
        try:
            sock.bind(('127.0.0.1',47641))
            return False
        except OSError:
            return True

def start():
    if busy():
        return
    env={**os.environ,'PYTHONIOENCODING':'utf-8','PYTHONUNBUFFERED':'1'}
    with LOG.open('w',encoding='utf-8') as log:
        st.session_state.worker=subprocess.Popen(
            [sys.executable,str(ROOT/'src/streaming.py')],cwd=ROOT,
            stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,env=env)

@st.fragment(run_every=5)
def monitor():
    worker=st.session_state.get('worker')
    active=busy() or (worker is not None and worker.poll() is None)
    try:
        label=json.loads(STATE.read_text())['label']
    except (OSError,ValueError,KeyError):
        label='Prêt'
    if not active and not label.startswith('Erreur'):
        label='En pause' if STATE.exists() else 'Prêt'
    c1,c2,c3=st.columns([1,1,3])
    if c1.button('▶ Démarrer',type='primary',disabled=active,use_container_width=True):
        start()
        st.rerun()
    if c2.button('■ Arrêter',disabled=not active,use_container_width=True):
        STOP.touch()
        st.info('Arrêt demandé. Les fichiers déjà déposés seront traités.')
    deposited=sum(1 for _ in (BASE/'input').glob('traffic_*.csv'))
    c3.write(f'**{label}** · {deposited:,} / 2 204 CSV déposés')
    st.progress(min(1.,deposited/2204))
    if LOG.exists():
        with st.expander('Journal Spark',expanded=label.startswith('Erreur')):
            with LOG.open('rb') as f:
                f.seek(max(0,LOG.stat().st_size-4000))
                st.code(f.read().decode('utf-8','replace'))
    data=pd.DataFrame(db.get_live_traffic(2204))
    if data.empty:
        st.info('Le premier résultat apparaîtra après le chargement du modèle et le traitement du premier lot.' if active else 'Cliquez sur Démarrer pour publier les observations de juillet 2018.')
        return
    data=data.sort_values('date_time')
    r=data.iloc[-1]
    stats=pd.DataFrame()
    with db.connection() as conn:
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name='stream_stats'").fetchone():
            stats=pd.read_sql_query('SELECT * FROM stream_stats ORDER BY date_time',conn)
    data['date_time']=pd.to_datetime(data.date_time)
    data['prediction_time']=pd.to_datetime(data.prediction_time)
    a,b,c,d=st.columns(4)
    a.metric('Volume observé',f"{r.actual_volume:,.0f} véh/h")
    a.caption(r.date_time)
    b.metric('Prévision H+1',f"{r.predicted_volume:,.0f} véh/h")
    b.caption(r.prediction_time)
    c.metric('Risque prévu',levels.get(r.congestion_level,r.congestion_level))
    c.caption(f'Élevé dès {Q75:.0f} · Très élevé dès {Q90:.0f}')
    d.metric(r.weather,f"{r.temperature:.1f} °C")
    d.caption('Météo observée')
    if r.congestion_level in ('High','Very High'):
        show=st.error if r.congestion_level=='Very High' else st.warning
        show(f"Risque {levels[r.congestion_level].lower()} à {r.prediction_time} · {r.predicted_volume:.0f} véhicules prévus.")
    if not stats.empty and stats.iloc[-1].method=='Persistance':
        st.warning('Historique incomplet. Le dernier volume observé sert de prévision de secours.')
    hist=data.tail(48)
    fig=go.Figure()
    for col,field,title,color in [('date_time','actual_volume','Observé','#15314b'),('prediction_time','predicted_volume','Prévu à H+1','#1976da')]:
        fig.add_scatter(x=hist[col],y=hist[field],mode='lines+markers',name=title,line=dict(color=color,width=2.5))
    fig.add_hline(y=Q75,line_dash='dot',line_color='#d77513')
    fig.add_hline(y=Q90,line_dash='dot',line_color='#c43e38')
    fig.update_yaxes(title='Véhicules / heure',rangemode='tozero')
    st.plotly_chart(style_fig(fig,'Dernières observations et prévisions à leur heure cible',350),use_container_width=True)
    a,b,c,d=st.columns(4)
    a.metric('Messages traités',len(data))
    b.metric('Calcul du dernier lot',f"{r.processing_time:.2f} s")
    if not stats.empty:
        c.metric('Latence du dernier CSV',f"{stats.iloc[-1].latency:.2f} s")
        d.metric('Débit de calcul',f"{stats.iloc[-1].rate:.2f} msg/s")
        st.caption('Latence du dépôt du CSV à l’écriture SQLite. Le débit mesure le nombre de lignes par seconde de calcul du lot.')
    tab1,tab2,tab3=st.tabs(['Historique','Alertes','Performances'])
    with tab1:
        st.dataframe(data.sort_values('date_time',ascending=False).head(100),hide_index=True)
        st.download_button('Exporter les observations',data.to_csv(index=False).encode('utf-8-sig'),'trafic_live.csv')
    with tab2:
        alerts=db.get_live_alerts(100)
        if alerts:
            st.dataframe(pd.DataFrame(alerts),hide_index=True)
        else:
            st.info('Aucune alerte enregistrée pour ce flux.')
    with tab3:
        if not stats.empty:
            st.line_chart(stats.set_index('date_time').latency.tail(100))
            st.dataframe(stats[['date_time','batch_id','method','latency','rate']].tail(50),hide_index=True)
monitor()
