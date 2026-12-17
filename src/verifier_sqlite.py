"""Vérifier les deux interfaces dans une base temporaire, puis initialiser avec --init."""
import sys
import tempfile
from pathlib import Path
import database as db

original = Path(db.DB_PATH)
with tempfile.TemporaryDirectory() as folder:
    db.DB_PATH = Path(folder) / "test.db"
    db.create_database()
    for i in range(2):
        db.insert_traffic("2018-07-01 00:00:00", 6000, "Very High")
        db.insert_alert("2018-07-01 00:00:00", "I-94", "Very High", "Test")
        db.insert_live_traffic("2018-07-01 23:00:00", 20, "Clear", 1300, 7000, 0.2)
        db.insert_live_traffic("2018-07-02 00:00:00", 20, "Clear", 7000, 900, 0.3)
    db.create_database()
    assert len(db.get_latest_traffic()) == len(db.get_alerts()) == 1
    assert len(db.get_latest_traffic()[0]) == 4 and len(db.get_alerts()[0]) == 5
    assert len(db.get_live_traffic()) == 2 and len(db.get_live_alerts()) == 1
    assert db.get_live_alerts()[0]["prediction_time"] == "2018-07-02 00:00:00"
    print("OK - P3, H+1, alertes et doublons")
db.DB_PATH = original
if "--init" in sys.argv:
    if original.exists():
        from datetime import datetime
        import sqlite3
        from contextlib import closing
        folder = Path.home() / "SmartTraffic_backups"
        folder.mkdir(exist_ok=True)
        backup = folder / datetime.now().strftime("traffic_%Y%m%d_%H%M%S_%f.db")
        with db.connection() as source, closing(sqlite3.connect(backup)) as dest:
            source.backup(dest)
        print("Sauvegarde :", backup)
    db.create_database()
    print("Base initialisée :", original)
