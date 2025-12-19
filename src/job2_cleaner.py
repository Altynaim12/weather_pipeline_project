import json
import os
import pandas as pd
from kafka import KafkaConsumer
from dotenv import load_dotenv
from db_utils import connect, init_db

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_RAW", "raw_events")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "job2_cleaner_group")
IDLE_STOP_SECONDS = int(os.getenv("IDLE_STOP_SECONDS", "10"))

def _to_dt(s: str):
    try:
        return pd.to_datetime(s, utc=True)
    except Exception:
        return pd.NaT

def main() -> None:
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=IDLE_STOP_SECONDS * 1000,
        max_poll_records=500,
    )

    rows = [msg.value for msg in consumer]
    if not rows:
        print("No new messages in Kafka for this batch.")
        return

    df = pd.DataFrame(rows)

    # Cleaning (Pandas):
    # 1) Drop missing critical fields
    df = df.dropna(subset=["startTime", "temperature", "temperatureUnit"])

    # 2) Convert types
    df["start_time"] = df["startTime"].apply(_to_dt)
    df["end_time"] = df["endTime"].apply(_to_dt)
    df["temperature"] = pd.to_numeric(df["temperature"], errors="coerce")
    df = df.dropna(subset=["start_time", "temperature"])

    # 3) Normalize strings
    for col in ["shortForecast", "windSpeed", "windDirection", "temperatureUnit"]:
        if col in df.columns:
            df[col] = df[col].astype(str).str.strip()

    cleaned = pd.DataFrame({
        "start_time": df["start_time"].dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "end_time": df["end_time"].dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "temperature": df["temperature"],
        "temperature_unit": df.get("temperatureUnit"),
        "wind_speed": df.get("windSpeed"),
        "wind_direction": df.get("windDirection"),
        "short_forecast": df.get("shortForecast"),
        "detailed_forecast": df.get("detailedForecast"),
        "updated": df.get("updated"),
        "lat": pd.to_numeric(df.get("lat"), errors="coerce"),
        "lon": pd.to_numeric(df.get("lon"), errors="coerce"),
    }).dropna(subset=["start_time"])

    conn = connect()
    init_db(conn)

    cur = conn.cursor()
    cur.executemany(
        """INSERT OR IGNORE INTO events
        (start_time, end_time, temperature, temperature_unit, wind_speed, wind_direction,
         short_forecast, detailed_forecast, updated, lat, lon)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        cleaned[[
            "start_time","end_time","temperature","temperature_unit","wind_speed","wind_direction",
            "short_forecast","detailed_forecast","updated","lat","lon"
        ]].itertuples(index=False, name=None)
    )
    conn.commit()
    conn.close()

    consumer.commit()
    consumer.close()

    print(f"Inserted (or ignored) {len(cleaned)} rows into SQLite events table.")

if __name__ == "__main__":
    main()
