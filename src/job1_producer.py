import json
import os
import time
import requests
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

LAT = float(os.getenv("LAT", "38.8977"))
LON = float(os.getenv("LON", "-77.0365"))
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_RAW", "raw_events")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "60"))
RUN_SECONDS = int(os.getenv("RUN_SECONDS", "3600"))
USER_AGENT = os.getenv("USER_AGENT", "kbtu-final-project/1.0 (contact: student@example.com)")

def get_forecast_hourly_url(lat: float, lon: float) -> str:
    points_url = f"https://api.weather.gov/points/{lat:.4f},{lon:.4f}"
    r = requests.get(points_url, headers={"User-Agent": USER_AGENT, "Accept": "application/geo+json"})
    r.raise_for_status()
    data = r.json()
    return data["properties"]["forecastHourly"]

def fetch_hourly_payload(forecast_url: str) -> dict:
    r = requests.get(forecast_url, headers={"User-Agent": USER_AGENT, "Accept": "application/geo+json"})
    r.raise_for_status()
    return r.json()

def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        linger_ms=50,
    )

    forecast_url = get_forecast_hourly_url(LAT, LON)
    print("forecastHourly:", forecast_url)

    start_ts = time.time()
    last_seen = set()

    while True:
        payload = fetch_hourly_payload(forecast_url)
        props = payload.get("properties", {})
        updated = props.get("updated")
        periods = props.get("periods", [])

        sent = 0
        for p in periods:
            st = p.get("startTime")
            if not st or st in last_seen:
                continue

            msg = {
                "startTime": p.get("startTime"),
                "endTime": p.get("endTime"),
                "temperature": p.get("temperature"),
                "temperatureUnit": p.get("temperatureUnit"),
                "windSpeed": p.get("windSpeed"),
                "windDirection": p.get("windDirection"),
                "shortForecast": p.get("shortForecast"),
                "detailedForecast": p.get("detailedForecast"),
                "updated": updated,
                "lat": LAT,
                "lon": LON,
            }
            producer.send(TOPIC, msg)
            last_seen.add(st)
            sent += 1

        producer.flush()
        print(f"Sent {sent} new messages. updated={updated}")

        if RUN_SECONDS > 0 and (time.time() - start_ts) >= RUN_SECONDS:
            print("RUN_SECONDS reached. Exiting producer.")
            break

        time.sleep(POLL_SECONDS)

if __name__ == "__main__":
    main()
