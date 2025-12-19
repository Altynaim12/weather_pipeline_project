import pandas as pd
from datetime import datetime, timezone
from db_utils import connect, init_db

def main() -> None:
    conn = connect()
    init_db(conn)

    df = pd.read_sql_query("SELECT start_time, temperature FROM events", conn)
    if df.empty:
        print("No data in events table yet.")
        conn.close()
        return

    df["start_time"] = pd.to_datetime(df["start_time"], utc=True, errors="coerce")
    df["temperature"] = pd.to_numeric(df["temperature"], errors="coerce")
    df = df.dropna(subset=["start_time", "temperature"])

    df["day"] = df["start_time"].dt.strftime("%Y-%m-%d")

    summary = (
        df.groupby("day")["temperature"]
          .agg(min_temp="min", max_temp="max", avg_temp="mean", n_rows="count")
          .reset_index()
    )
    summary["computed_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    cur = conn.cursor()
    cur.executemany(
        """INSERT INTO daily_summary (day, min_temp, max_temp, avg_temp, n_rows, computed_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(day) DO UPDATE SET
            min_temp=excluded.min_temp,
            max_temp=excluded.max_temp,
            avg_temp=excluded.avg_temp,
            n_rows=excluded.n_rows,
            computed_at=excluded.computed_at""",
        summary[["day","min_temp","max_temp","avg_temp","n_rows","computed_at"]].itertuples(index=False, name=None)
    )
    conn.commit()
    conn.close()
    print(f"Upserted {len(summary)} rows into daily_summary.")

if __name__ == "__main__":
    main()
