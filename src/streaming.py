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
    from feature_engineering import INPUT_COLUMNS,LAG_HOURS,add_calendar_features,drop_incomplete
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
        # Seuls les volumes passés sont utiles aux retards et aux fenêtres.
        # Une clé correspond à une heure réelle, y compris quand la série a des trous.
        from datetime import timedelta
        from statistics import stdev
        hour = timedelta(hours=1)
        cache = dict(zip(seed.date_time.array.to_pydatetime(), seed.traffic_volume.astype(float)))
        names = {datetime.strptime(f.stem[-14:], '%Y-%m-%d_%Hh'): f.name
                 for f in (BASE/'ready').glob('traffic_*.csv')}
        def volume_at(t):
            if t not in cache and t in names:
                path = INBOX / names[t]
                if path.is_file():
                    with path.open(encoding='utf-8-sig', newline='') as f:
                        cache[t] = float(next(csv.DictReader(f))['traffic_volume'])
            return cache.get(t)

        def process(batch, batch_id):
            start = time.perf_counter()
            rows = batch.withColumn('date_time', F.date_format('date_time','yyyy-MM-dd HH:mm:ss')).collect()
            if not rows:
                return
            rows.sort(key=lambda row: row.date_time)
            records = []
            for r in rows:
                t = datetime.fromisoformat(r.date_time)
                cache[t] = float(r.traffic_volume)
                window = [volume_at(t - h*hour) for h in range(24)]
                lags = {f'lag_{h}': volume_at(t - h*hour) for h in LAG_HOURS}
                w3 = [v for v in window[:3] if v is not None]
                w24 = [v for v in window if v is not None]
                if len(w24) < 18 or None in lags.values():
                    continue
                records.append(dict(date_time=r.date_time, traffic_volume=float(r.traffic_volume),
                    weather_main=r.weather_main, temperature=r.temperature, rain_1h=r.rain_1h,
                    snow_1h=r.snow_1h, clouds_all=r.clouds_all, **lags,
                    rolling_mean_3=sum(w3)/len(w3), rolling_mean_24=sum(w24)/len(w24),
                    rolling_std_24=stdev(w24), is_holiday=int(r.holiday not in (None,'None'))))
            values = {}
            if records:
                # Seules les nouvelles lignes passent dans le pipeline Spark ML de P2.
                frame = spark.createDataFrame(pd.DataFrame(records))
                frame = frame.withColumn('prediction_time',F.expr('cast(date_time as timestamp) + interval 1 hour'))
                usable = drop_incomplete(add_calendar_features(frame), with_target=False)
                forecasts = predict(model,usable).select('date_time','predicted_volume').collect()
                values = {r.date_time:r.predicted_volume for r in forecasts}
            cutoff = datetime.fromisoformat(rows[-1].date_time) - 192*hour
            for key in list(cache):
                if key <= cutoff:
                    del cache[key]
            elapsed = time.perf_counter()-start
            # Toute la sortie du lot est validée ensemble, y compris les statistiques.
            with db.connection() as con:
                for row in rows:
                    t = row.date_time
                    method = 'Random Forest' if t in values else 'Persistance'
                    volume = values.get(t,row.traffic_volume)
                    arrival = (INBOX/names[datetime.fromisoformat(t)]).stat().st_mtime
                    db.insert_live_traffic(t,row.temperature,row.weather_main,row.traffic_volume,
                                           volume,elapsed,connection_batch=con)
                    end = time.time()
                    con.execute('INSERT OR IGNORE INTO stream_stats VALUES(?,?,?,?,?,?,?)',
                        (t,batch_id,method,arrival,end,max(0,end-arrival),len(rows)/max(elapsed,1e-6)))
                    print(t,row.traffic_volume,'->',volume,method,flush=True)

        def missing():
            expected = {str(t) for t,name in names.items() if (INBOX/name).is_file()}
            with db.connection() as con:
                stored = {r[0] for r in con.execute(
                    'SELECT date_time FROM live_traffic INNER JOIN stream_stats USING(date_time)')}
            return expected - stored

        source=(spark.readStream.schema(STREAMING_SCHEMA).option('header','true')
                .option('mode','FAILFAST').option('maxFilesPerTrigger',24)
                .option('pathGlobFilter','traffic_*.csv').csv(str(INBOX)))
        writer=(source.writeStream.foreachBatch(process)
                .option('checkpointLocation',str(CHECK)).queryName('smarttraffic'))
        query=(writer.trigger(availableNow=True) if once else writer.trigger(processingTime='1 second')).start()
        status('En cours')
        if once:
            query.awaitTermination()
        else:
            simulate(limit=limit,stop=lambda: STOP.exists() or not query.isActive)
            status('Fin du traitement des fichiers déposés')
            query.processAllAvailable()
            if query.exception():
                raise query.exception()
            query.stop()
            if missing():
                status('Traitement des derniers fichiers')
                query = writer.trigger(availableNow=True).start()
                query.awaitTermination()
        pending = missing()
        if pending:
            raise RuntimeError(f"{len(pending)} heure(s) absente(s) de SQLite, première : {min(pending)}. Vérifier le checkpoint et la base.")
        print("Tous les fichiers déposés sont enregistrés.", flush=True)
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
