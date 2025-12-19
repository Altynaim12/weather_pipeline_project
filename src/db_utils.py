import os
import sqlite3
from typing import Optional

def get_sqlite_path(default: str = "data/app.db") -> str:
    return os.getenv("SQLITE_PATH", default)

def connect(sqlite_path: Optional[str] = None) -> sqlite3.Connection:
    path = sqlite_path or get_sqlite_path()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn

def init_db(conn: sqlite3.Connection) -> None:
    conn.execute('''
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            start_time TEXT NOT NULL UNIQUE,
            end_time TEXT,
            temperature REAL,
            temperature_unit TEXT,
            wind_speed TEXT,
            wind_direction TEXT,
            short_forecast TEXT,
            detailed_forecast TEXT,
            updated TEXT,
            lat REAL,
            lon REAL
        );
    ''')

    conn.execute('''
        CREATE TABLE IF NOT EXISTS daily_summary (
            day TEXT PRIMARY KEY,
            min_temp REAL,
            max_temp REAL,
            avg_temp REAL,
            n_rows INTEGER,
            computed_at TEXT
        );
    ''')
    conn.commit()
