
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
from pathlib import Path
import json
from congestion import Q25,Q75,Q90

base = Path(ROOT)/'results'
m = json.loads((base/'p3_metrics.json').read_text())
df = pd.read_csv(base/'congestion_results.csv',parse_dates=['date_time'])
p = pd.read_csv(base/'p3_predictions.csv',parse_dates=['date_time'])
levels = ['Low','Moderate','High','Very High']
colors = dict(zip(levels,RISK_COLORS.values()))
st.title('Risque de congestion sur l’I-94')
st.caption('Le volume horaire sert à estimer le risque. Aucune vitesse ni durée de trajet ne permet de confirmer un embouteillage.')
for col,title,value in zip(st.columns(4),['Heures observées','Q25 · véh/h','Q75 · véh/h','Q90 · véh/h'],[len(df),Q25,Q75,Q90]):
    col.metric(title,f'{value:,.0f}'.replace(',',' '))
st.caption('Seuils calculés sur les données d’entraînement. À chaque seuil, on passe au niveau supérieur.')
def plot(fig,title):
    st.plotly_chart(style_fig(fig,title,360),use_container_width=True)
def matrix(a,b,title):
    counts=pd.crosstab(a,b).reindex(index=levels,columns=levels,fill_value=0)
    plot(px.imshow(counts,text_auto=True,color_continuous_scale='Blues',aspect='auto'),title)

a,b,c,d = st.tabs(['Historique','K-Means','Prévisions H+1','Alertes'])
with a:
    period=st.selectbox('Période',['Toutes','train','validation','test','streaming'])
    view=(df if period=='Toutes' else df[df.periode==period]).copy()
    view['risque']=100*(view.traffic_volume>=Q75)
    st.metric('Heures à risque élevé ou très élevé',f"{view.risque.mean():.1f} %")
    plot(px.histogram(view,x='traffic_volume',color='threshold_level',color_discrete_map=colors,nbins=80),'Volume horaire par niveau de risque')
    view['Jour']=view.date_time.dt.dayofweek.map(dict(enumerate(['Lun','Mar','Mer','Jeu','Ven','Sam','Dim'])))
    heat=view.pivot_table(index='Jour',columns='hour',values='risque').reindex(['Lun','Mar','Mer','Jeu','Ven','Sam','Dim'])
    plot(px.imshow(heat,aspect='auto',color_continuous_scale='Oranges',labels={'color':'%','x':'Heure'}),'Part des heures à risque élevé ou très élevé (%)')
    plot(px.line(view.set_index('date_time').risque.resample('W').mean().reset_index(),x='date_time',y='risque'),'Évolution hebdomadaire du risque élevé ou très élevé (%)')
with b:
    x,y,z=st.columns(3)
    x.metric('K retenu',m['k'])
    y.metric('Silhouette sur le test',f"{m['test']:.3f}")
    z.metric('Accord binaire sur le test',f"{100*m['agreement']:.1f} %")
    st.write(f"Le coude estimé se situe à **K = {m['elbow']}**. La silhouette de validation est maximale à **K = {m['k']}**. Ce second critère détermine le modèle retenu.")
    selection=pd.read_csv(base/'p3_selection_k.csv')
    left,right=st.columns(2)
    for col,field,label,mark,color in [
        (left,'inertie_train','Inertie sur l’entraînement',m['elbow'],'#08776d'),
        (right,'silhouette_validation','Silhouette sur la validation',m['k'],'#2456a0')]:
        with col:
            chart=px.line(selection,x='k',y=field,markers=True,labels={'k':'Nombre de groupes (K)',field:label})
            chart.update_traces(line_color=color,marker_color=color)
            chart.add_vline(x=mark,line_dash='dot',line_color='#c14b18')
            chart.update_xaxes(dtick=1)
            plot(chart,'Méthode du coude' if col is left else 'Silhouette sur la validation')
    st.caption('Le coude correspond au plus grand écart sous la droite reliant les extrémités de la courbe normalisée. La silhouette mesure la séparation des groupes sur des heures hors entraînement.')
    with st.expander('Résultats numériques pour K de 2 à 8'):
        st.dataframe(selection,hide_index=True)
    test=df[df.periode=='test'].copy()
    test['Groupe']=test.kmeans_cluster.astype(str)
    plot(px.box(test,x='Groupe',y='traffic_volume',color='Groupe'),'Distribution du volume par groupe sur le test')
    st.caption('Accord binaire entre le groupe au centre le plus élevé et les volumes à partir de Q75. Les deux centres sont dans la tranche modérée, donc leur seule classe ne distingue pas les groupes.')
    st.dataframe(pd.crosstab(test.threshold_level,test.kmeans_cluster).reindex(levels,fill_value=0))
with c:
    st.metric('Accord des niveaux observés et prévus',f"{100*m['match']:.2f} %")
    st.caption(f"{len(p)} prévisions de P2 comparées à l’heure cible parmi {len(test)} heures de test.")
    matrix(p.observed_level,p.predicted_level,'Niveau observé en lignes et prévu en colonnes')
    st.dataframe(p.loc[p.observed_level!=p.predicted_level,['date_time','actual_volume','predicted_volume','observed_level','predicted_level']],hide_index=True)
with d:
    create_database()
    with st.form('manual'):
        volume=st.number_input('Véhicules par heure',0,100000,6500)
        stamp=st.text_input('Heure observée',pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S'))
        location=st.text_input('Localisation','I-94')
        submit=st.form_submit_button('Évaluer le risque')
    if submit:
        level=detect_congestion(volume)
        msg=generate_alert(level,stamp,location)['message']
        insert_traffic(stamp,volume,level)
        if level in ['High','Very High']:
            insert_alert(stamp,location,level,msg)
        dict(zip(levels,[st.success,st.info,st.warning,st.error]))[level](msg)
    st.write('Dernières observations manuelles')
    st.dataframe(pd.DataFrame(get_latest_traffic(20),columns=['ID','Date','Volume','Risque']),hide_index=True)
    st.write('Alertes manuelles')
    st.dataframe(pd.DataFrame(get_alerts(20),columns=['ID','Date','Lieu','Niveau','Message']),hide_index=True)
