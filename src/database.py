
import sqlite3
import os

# Chemin de la base de données
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB_PATH = os.path.join(BASE_DIR, "database", "traffic.db")


def create_database():
    """Create the database and its tables."""
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS traffic (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            date_time TEXT UNIQUE,
            traffic_volume REAL,
            congestion_level TEXT
        )
    """)

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            date_time TEXT,
            location TEXT,
            level TEXT,
            message TEXT
        )
    """)

    conn.commit()
    conn.close()


def insert_traffic(date_time, traffic_volume, congestion_level):
    """Insert traffic data without duplicates."""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        INSERT OR IGNORE INTO traffic
        (date_time, traffic_volume, congestion_level)
        VALUES (?, ?, ?)
    """, (str(date_time), traffic_volume, congestion_level))

    conn.commit()
    conn.close()


def insert_alert(date_time, location, level, message):
    """Insert a congestion alert."""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        INSERT INTO alerts (date_time, location, level, message)
        VALUES (?, ?, ?, ?)
    """, (str(date_time), location, level, message))

    conn.commit()
    conn.close()


def get_latest_traffic(limit=10):
    """Get the latest traffic records."""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        SELECT * FROM traffic
        ORDER BY date_time DESC
        LIMIT ?
    """, (limit,))

    rows = cursor.fetchall()
    conn.close()

    return rows


def get_alerts(limit=50):
    """Get the latest congestion alerts."""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        SELECT * FROM alerts
        ORDER BY date_time DESC
        LIMIT ?
    """, (limit,))

    rows = cursor.fetchall()
    conn.close()

    return rows
