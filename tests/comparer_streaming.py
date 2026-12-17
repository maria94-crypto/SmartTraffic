"""Mesurer deux versions sur les mêmes fichiers, sans toucher au flux de démonstration."""
import argparse
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import shutil
from contextlib import closing
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]

def trial(name,script,n):
    with tempfile.TemporaryDirectory(prefix="trafic_",ignore_cleanup_errors=True) as tmp:
        w = Path(tmp)
        for d in ('src','models/best_model','data/processed/cleaned_traffic.parquet'):
            shutil.copytree(ROOT/d,w/d,ignore=shutil.ignore_patterns('__pycache__'))
        for item in ('database/init.sql','models/thresholds.json'):
            (w/item).parent.mkdir(exist_ok=True,parents=True)
            shutil.copy2(ROOT/item,w/item)
        if script:
            shutil.copy2(script,w/'src/streaming.py')
        # Uniquement les n premiers fichiers dans cette copie privée.
        base=Path('data/streaming')
        (w/base/'ready').mkdir(parents=True)
        for f in sorted((ROOT/base/'ready').glob('traffic_*.csv'))[:n]:
            shutil.copyfile(f,w/base/'ready'/f.name)
        with (ROOT/base/'streaming_data.csv').open('rb') as src:
            (w/base/'streaming_data.csv').write_bytes(b''.join(src.readline() for _ in range(n+1)))
        print('Essai',name,flush=True)
        subprocess.run(
            [
                sys.executable,
                str(w / "src" / "streaming.py"),
                "--limit",
                str(n)
            ],
            cwd=w,
            env={**os.environ, "PYTHONUNBUFFERED": "1"},
            check=True
        )
        with closing(sqlite3.connect(w/'database/traffic.db')) as c:
            data=pd.read_sql_query("""SELECT t.*,s.batch_id,s.method,s.latency,s.arrival,s.finished,
             a.alert_level FROM live_traffic t JOIN stream_stats s USING(date_time)
             LEFT JOIN live_alerts a ON t.id=a.traffic_id ORDER BY t.date_time""",c)
        if len(data)!=n or not data.date_time.is_unique:
            raise RuntimeError(f'{name} : {len(data)} observations pour {n} attendues')
        return data

def summarize(name,data):
    durations=data.groupby('batch_id').processing_time.first()
    return dict(version=name,messages=len(data),lots=len(durations),
        latence_moyenne_s=data.latency.mean(),p95_s=data.latency.quantile(.95),
        calcul_par_message_s=durations.sum()/len(data),
        debit_calcul_msg_s=len(data)/durations.sum(),
        debit_global_msg_s=len(data)/(data.finished.max()-data.arrival.min()),
        alertes=data.alert_level.notna().sum())

def compare(old,new):
    keys=['date_time','actual_volume','prediction_time','predicted_volume','congestion_level','method','alert_level']
    pd.testing.assert_frame_equal(old[keys].reset_index(drop=True),new[keys].reset_index(drop=True),check_exact=True)
    return pd.DataFrame([summarize('Avant',old),summarize('Après',new)])

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--n',type=int,default=10)
    n=parser.parse_args().n
    if not 2<=n<=2204:
        parser.error('Choisir de 2 à 2204 observations.')
    baseline=trial('avant',ROOT/'tests/reference/streaming_avant.py',n)
    optimized=trial('après',None,n)
    comparison=compare(baseline,optimized)
    dest=ROOT/'results/comparaison_streaming_pc.csv'
    dest.parent.mkdir(exist_ok=True)
    comparison.to_csv(dest,index=False)
    print(comparison.round(4).to_string(index=False))
    print('Prévisions, heures cibles et alertes identiques. Résultats dans',dest)
