
CREATE TABLE IF NOT EXISTS traffic (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    date_time TEXT UNIQUE,
    traffic_volume REAL,
    congestion_level TEXT
);

CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    date_time TEXT,
    location TEXT,
    level TEXT,
    message TEXT
);

-- Conserver les données manuelles de la page 3 séparées des prévisions.
CREATE TRIGGER IF NOT EXISTS ignore_duplicate_manual_alert
BEFORE INSERT ON alerts
WHEN EXISTS (SELECT 1 FROM alerts WHERE date_time IS NEW.date_time
    AND location IS NEW.location AND level IS NEW.level AND message IS NEW.message)
BEGIN
    SELECT RAISE(IGNORE);
END;

CREATE TABLE IF NOT EXISTS live_traffic (
    id INTEGER PRIMARY KEY,
    date_time TEXT NOT NULL UNIQUE,
    prediction_time TEXT NOT NULL,
    temperature REAL NOT NULL,
    weather TEXT NOT NULL,
    actual_volume INTEGER NOT NULL CHECK(actual_volume >= 0),
    predicted_volume REAL NOT NULL CHECK(predicted_volume >= 0),
    congestion_level TEXT NOT NULL,
    processing_time REAL NOT NULL CHECK(processing_time >= 0),
    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
    CHECK(prediction_time = datetime(date_time, '+1 hour'))
);

CREATE TABLE IF NOT EXISTS live_alerts (
    id INTEGER PRIMARY KEY,
    traffic_id INTEGER NOT NULL UNIQUE REFERENCES live_traffic(id),
    alert_level TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
