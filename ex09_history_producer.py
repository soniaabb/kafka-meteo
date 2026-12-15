
import argparse

import requests

from common import ARCHIVE_URL, json_producer
from geocoding import geocode

TOPIC = "weather_history_raw"
DAILY_VARS = [
    "temperature_2m_max", "temperature_2m_min", "temperature_2m_mean",
    "precipitation_sum", "wind_speed_10m_max", "wind_gusts_10m_max", "weather_code",
]


def fetch_history(lat, lon, start, end):
    params = {
        "latitude": lat, "longitude": lon,
        "start_date": start, "end_date": end,
        "daily": ",".join(DAILY_VARS),
        "wind_speed_unit": "ms",      # vent directement en m/s
        "timezone": "UTC",
    }
    r = requests.get(ARCHIVE_URL, params=params, timeout=120)
    r.raise_for_status()
    return r.json()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("city")
    parser.add_argument("country")
    parser.add_argument("--start", default="2015-01-01")
    parser.add_argument("--end", default="2024-12-31")
    args = parser.parse_args()

    place = geocode(args.city, args.country)
    data = fetch_history(place["latitude"], place["longitude"], args.start, args.end)
    daily = data["daily"]            # {"time": [...], "temperature_2m_max": [...], ...}

    producer = json_producer()
    n = len(daily["time"])
    for i in range(n):
        # On "dé-colonne" la réponse : 1 dict par jour
        msg = {"city": place["city"], "country": place["country"],
               "latitude": place["latitude"], "longitude": place["longitude"],
               "date": daily["time"][i]}
        for var in DAILY_VARS:
            msg[var] = daily[var][i]
        producer.send(TOPIC, key=place["city"], value=msg)
    producer.flush()
    print(f"{n} jours envoyés dans {TOPIC} pour {place['city']} ({args.start} -> {args.end})")


if __name__ == "__main__":
    main()
