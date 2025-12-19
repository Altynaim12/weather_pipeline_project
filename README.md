# Final Group Project: Weather.gov (NWS) Streaming + Batch Pipeline

Implements the required 3-job pipeline:

1) **DAG 1 (pseudo-streaming)**: Weather.gov API -> Kafka topic (`raw_events`)
2) **DAG 2 (@hourly)**: Kafka -> Pandas cleaning -> SQLite (`events`)
3) **DAG 3 (@daily)**: SQLite analytics -> SQLite (`daily_summary`)

## Quick start (local)

### 0) Create .env
Copy `.env.example` to `.env` and edit if needed.

### 1) Install deps
```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
pip install -r requirements.txt
```

### 2) Start Kafka
Start Zookeeper + Kafka (or KRaft depending on your Kafka version) and create topic:
```bash
kafka-topics --bootstrap-server localhost:9092 --create --topic raw_events --partitions 1 --replication-factor 1
```

### 3) Run jobs without Airflow (recommended first)
Terminal A (optional consumer to observe messages):
```bash
kafka-console-consumer --bootstrap-server localhost:9092 --topic raw_events --from-beginning
```

Terminal B:
```bash
python src/job1_producer.py
```

Terminal C:
```bash
python src/job2_cleaner.py
python src/job3_analytics.py
```

SQLite file is saved in `data/app.db`.

## Data model

### events
Cleaned hourly forecast rows. Unique key: `start_time` (ISO timestamp).

### daily_summary
Daily aggregates per UTC day: min/max/avg temperature, count of rows.

## Notes
- Weather.gov requires a **User-Agent** header. This project sets it from `.env`.
- NWS Weather.gov primarily covers the United States. Use US coordinates in `.env`.
