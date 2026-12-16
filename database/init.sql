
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
