"""P4. Une requête Spark locale, une source de CSV, une sortie SQLite."""
import os, sys, time, argparse, json, traceback
from pathlib import Path
from datetime import datetime
from simulation import BASE, simulate
import database as db

ROOT=BASE.parents[1]
INBOX=BASE/'input'
CHECK=BASE/'checkpoints'
STOP=BASE/'stop'
STATE=BASE/'state.json'
os.environ['PYSPARK_PYTHON']=sys.executable
os.environ.setdefault('SPARK_LOCAL_IP','127.0.0.1')

def status(label):
    tmp=STATE.with_suffix('.tmp')
    tmp.write_text(json.dumps(dict(label=label,pid=os.getpid(),time=time.time())))
    tmp.replace(STATE)
    print(label,flush=True)

def run(once=False,limit=None):
    from preprocessing import STREAMING_SCHEMA,create_spark_session
    from pyspark.sql import functions as F
    from feature_engineering import INPUT_COLUMNS,prepare_streaming_features,update_history,drop_incomplete
    from prediction import load_model,predict
    import pandas as pd
    import csv
    db.create_database()
    INBOX.mkdir(exist_ok=True)
    CHECK.mkdir(exist_ok=True)
    with db.connection() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS stream_stats(
            date_time TEXT PRIMARY KEY, batch_id INTEGER, method TEXT,
            arrival REAL, finished REAL, latency REAL, rate REAL)""")
    spark=create_spark_session('SmartTraffic-P4','2g')
    query=None
    try:
        spark.sparkContext.setLogLevel('ERROR')
        spark.conf.set('spark.sql.shuffle.partitions','2')
        model=load_model(str(ROOT/'models/best_model'))
        seed=pd.read_parquet(ROOT/'data/processed/cleaned_traffic.parquet',
            columns=INPUT_COLUMNS,filters=[('periode','=','test')]).sort_values('date_time').tail(192)
        seed['holiday']=seed.holiday.fillna('None')
        seed['date_time']=pd.to_datetime(seed.date_time)
        # La liste de référence sert uniquement à retrouver les noms des fichiers.
        names={f.name[14:27]:f.name for f in (BASE/'ready').glob('traffic_*.csv')}
        def process(batch,batch_id):
            start=time.perf_counter()
            rows=batch.withColumn('date_time',F.date_format('date_time','yyyy-MM-dd HH:mm:ss')).collect()
            if not rows:
                return
            pdf=pd.DataFrame([r.asDict() for r in rows]).sort_values('date_time')
            pdf['date_time']=pd.to_datetime(pdf.date_time)
            first=pdf.date_time.min()
            # Reconstituer le contexte déjà livré, même après redémarrage de Spark.
            previous=[]
            for t in pd.date_range(first-pd.Timedelta(hours=192),periods=192,freq='h'):
                name=names.get(t.strftime('%Y-%m-%d_%H'))
                if name and (INBOX/name).is_file():
                    with (INBOX/name).open(encoding='utf-8-sig',newline='') as f:
                        previous.append(next(csv.DictReader(f)))
            history=seed
            if previous:
                old=pd.DataFrame(previous)
                for c in ['temperature','rain_1h','snow_1h','clouds_all','traffic_volume']:
                    old[c]=pd.to_numeric(old[c])
                history=update_history(history,old)
            history=update_history(history,pdf,max_hours=192+int((pdf.date_time.max()-first).total_seconds()/3600))
            feats=prepare_streaming_features(spark,history,pdf.date_time)
            # À la frontière de minuit, ne pas utiliser le jour férié d'une ligne future du lot.
            feats=feats.withColumn('is_holiday',(F.coalesce('holiday',F.lit('None'))!='None').cast('int'))
            usable=drop_incomplete(feats,with_target=False)
            forecasts=predict(model,usable).select(F.date_format('date_time','yyyy-MM-dd HH:mm:ss').alias('t'),'predicted_volume').collect()
            values={r.t:r.predicted_volume for r in forecasts}
            elapsed=time.perf_counter()-start
            for row in pdf.itertuples():
                t=str(row.date_time)
                method='Random Forest' if t in values else 'Persistance'
                volume=values.get(t,row.traffic_volume)
                arrival=(INBOX/names[row.date_time.strftime('%Y-%m-%d_%H')]).stat().st_mtime
                db.insert_live_traffic(t,row.temperature,row.weather_main,row.traffic_volume,volume,elapsed)
                end=time.time()
                with db.connection() as con:
                    con.execute('INSERT OR IGNORE INTO stream_stats VALUES(?,?,?,?,?,?,?)',
                        (t,batch_id,method,arrival,end,max(0,end-arrival),len(pdf)/max(elapsed,1e-6)))
                print(t,row.traffic_volume,'->',volume,method,flush=True)
        source=(spark.readStream.schema(STREAMING_SCHEMA).option('header','true')
                .option('mode','FAILFAST').option('maxFilesPerTrigger',24)
                .option('pathGlobFilter','traffic_*.csv').csv(str(INBOX)))
        writer=(source.writeStream.foreachBatch(process)
                .option('checkpointLocation',str(CHECK)).queryName('smarttraffic'))
        query=(writer.trigger(availableNow=True) if once else writer.trigger(processingTime='2 seconds')).start()
        status('En cours')
        if once:
            query.awaitTermination()
        else:
            simulate(limit=limit,stop=lambda: STOP.exists() or not query.isActive)
            status('Fin du traitement des fichiers déposés')
            query.processAllAvailable()
            if query.exception():
                raise query.exception()
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--once',action='store_true',help='Traiter les CSV déjà déposés puis quitter')
    parser.add_argument('--limit',type=int,help='Nombre de nouveaux fichiers à publier')
    args=parser.parse_args()
    if args.limit is not None and args.limit<1:
        parser.error('La limite doit être positive')
    import socket
    lock=socket.socket()
    try:
        lock.bind(('127.0.0.1',47641))
    except OSError:
        sys.exit('Un flux est déjà lancé ou le port local 47641 est occupé.')
    STOP.unlink(missing_ok=True)
    status('Démarrage de Spark')
    try:
        run(args.once,args.limit)
        status('Arrêté')
    except KeyboardInterrupt:
        status('Interrompu')
    except Exception as exc:
        traceback.print_exc()
        status('Erreur : '+str(exc)[:300])
        sys.exit(1)
