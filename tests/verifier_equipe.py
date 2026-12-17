"""Vérification locale sans écriture dans la base de démonstration."""
from pathlib import Path
import csv, json, sys, subprocess, sqlite3
from contextlib import closing
from datetime import datetime, timedelta
from importlib.util import find_spec
root=Path(__file__).resolve().parents[1]
def check(ok,msg):
    if not ok: raise RuntimeError(msg)
app=(root/'app.py').read_text(encoding='utf8')
for i in range(1,5):
    pages=list((root/'pages').glob(f'{i}_*.py'))
    check(len(pages)==1 and pages[0].name in app,f'Navigation P{i}')
    nb,= (root/'notebooks').glob(f'0{i}_*.ipynb')
    cells=json.loads(nb.read_text(encoding='utf8'))['cells']
    check(any(c['cell_type']=='code' and c['source'] for c in cells),nb.name)
for f in [root/'app.py',*root.glob('pages/*.py'),*root.glob('src/*.py')]:
    compile(f.read_bytes(),str(f),'exec')
for x in ['best_model','kmeans_spark','scaler_spark']:
    check(any((root/'models'/x/'metadata').glob('part-*')),x)
print('OK - Navigation déclarée, syntaxe Python, notebooks et métadonnées des modèles',flush=True)
for cmd in [['src/verifier_sqlite.py'],['src/simulation.py','--check']]:
    subprocess.run([sys.executable,*cmd],cwd=root,check=True)
with (root/'results/p3_predictions.csv').open(encoding='utf-8-sig') as f:
    rows=list(csv.DictReader(f))
check(len(rows)==4260,'Nombre de prévisions P3')
print('Accord P3',sum(r['observed_level']==r['predicted_level'] for r in rows),'sur',len(rows))
db=root/'database/traffic.db'
if db.exists():
    with closing(sqlite3.connect(db.as_uri()+'?mode=ro',uri=True)) as con:
        con.execute('BEGIN')
        traffic=con.execute('SELECT t.date_time,t.prediction_time,t.congestion_level,s.date_time,a.alert_level FROM live_traffic t LEFT JOIN stream_stats s USING(date_time) LEFT JOIN live_alerts a ON a.traffic_id=t.id').fetchall()
        dates=set()
        for dt,target,level,stat,alert in traffic:
            check(dt not in dates and dt==stat and datetime.fromisoformat(target)-datetime.fromisoformat(dt)==timedelta(hours=1),dt)
            check(alert==(level if level in ('High','Very High') else None),dt)
            dates.add(dt)
        files=list((root/'data/streaming/input').glob('traffic_*.csv'))
        deposited=[]
        for f in files:
            with f.open(encoding='utf-8-sig') as handle: deposited.append(next(csv.DictReader(handle))['date_time'])
        check(len(deposited)==len(dates) and set(deposited)==dates,'Écart CSV / base. Arrêter la simulation et vérifier le flux.')
        print('Flux local vérifié :',len(dates),'heures' if dates else 'heure, test à faire après la simulation')
else: print('Base de démonstration absente. Test du flux local à faire.')
for dep in ['pyspark','streamlit','pyarrow','plotly','pandas']:
    if not find_spec(dep): print('Module absent :',dep)
print('Vérifier les cinq écrans dans Streamlit avant la remise.')
