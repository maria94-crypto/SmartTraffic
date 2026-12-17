"""SQLite pour les pages 3 et 4 de SmartTraffic."""
from contextlib import contextmanager, closing, nullcontext
from pathlib import Path
from datetime import datetime, timedelta
import sqlite3

BASE = Path(__file__).resolve().parents[1] / "database"
DB_PATH = BASE / "traffic.db"


@contextmanager
def connection():
    with closing(sqlite3.connect(DB_PATH, timeout=15)) as db:
        db.execute("PRAGMA foreign_keys = ON")
        with db:
            yield db


def create_database():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    sql = (BASE / "init.sql").read_text(encoding="utf-8-sig")
    with connection() as db:
        db.executescript("BEGIN IMMEDIATE;\n" + sql + "\nCOMMIT;")


def insert_traffic(date_time, traffic_volume, congestion_level):
    with connection() as db:
        db.execute("""INSERT INTO traffic(date_time,traffic_volume,congestion_level)
                      VALUES(?,?,?) ON CONFLICT(date_time) DO NOTHING""",
                   (str(date_time), traffic_volume, congestion_level))


def insert_alert(date_time, location, level, message):
    with connection() as db:
        db.execute("INSERT INTO alerts(date_time,location,level,message) VALUES(?,?,?,?)",
                   (str(date_time), location, level, message))


def _read(sql, limit, dictionaries=False):
    with connection() as db:
        if dictionaries:
            db.row_factory = sqlite3.Row
        rows = db.execute(sql, (int(limit),)).fetchall()
        return [dict(row) for row in rows] if dictionaries else rows


def get_latest_traffic(limit=10):
    return _read("""SELECT id,date_time,traffic_volume,congestion_level
                    FROM traffic ORDER BY date_time DESC LIMIT ?""", limit)


def get_alerts(limit=50):
    return _read("""SELECT id,date_time,location,level,message
                    FROM alerts ORDER BY date_time DESC LIMIT ?""", limit)


def insert_live_traffic(date_time, temperature, weather, actual_volume,
                        predicted_volume, processing_time, *, connection_batch=None):
    """Prévision H+1 et alerte dans une même transaction. Première écriture conservée."""
    if __package__:
        from .congestion import detect_congestion, generate_alert
    else:
        from congestion import detect_congestion, generate_alert
    t = datetime.fromisoformat(str(date_time))
    if t.tzinfo or t.minute or t.second or t.microsecond:
        raise ValueError("Utiliser une heure entière du dataset sans fuseau horaire.")
    target = str(t + timedelta(hours=1))
    level = detect_congestion(float(predicted_volume))
    with (connection() if connection_batch is None else nullcontext(connection_batch)) as db:
        cursor = db.execute("""INSERT INTO live_traffic
            (date_time,prediction_time,temperature,weather,actual_volume,
             predicted_volume,congestion_level,processing_time)
            VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(date_time) DO NOTHING""",
            (str(t), target, float(temperature), weather, int(actual_volume),
             float(predicted_volume), level, float(processing_time)))
        if not cursor.rowcount:
            return False
        if level in ("High", "Very High"):
            alert = generate_alert(level, target, "I-94")
            db.execute("""INSERT INTO live_alerts(traffic_id,alert_level,message)
                          VALUES(?,?,?)""", (cursor.lastrowid, level, alert["message"]))
        return True


def get_live_traffic(limit=50):
    return _read("SELECT * FROM live_traffic ORDER BY date_time DESC LIMIT ?", limit, True)


def get_live_alerts(limit=50):
    return _read("""SELECT a.*,t.prediction_time,t.predicted_volume
                    FROM live_alerts a JOIN live_traffic t ON t.id=a.traffic_id
                    ORDER BY t.prediction_time DESC LIMIT ?""", limit, True)
