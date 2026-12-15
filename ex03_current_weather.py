"""
Exercice 3 – Producteur "current_weather" : interroge l'API Open-Meteo pour une
latitude/longitude et envoie la réponse dans le topic weather_stream.

    python ex03_current_weather.py 48.8566 2.3522               # Paris, toutes les 60 s
    python ex03_current_weather.py 48.8566 2.3522 --interval 10
    python ex03_current_weather.py 48.8566 2.3522 --once        # un seul envoi
"""
import argparse
import time

import requests

from common import FORECAST_URL, json_producer

TOPIC = "weather_stream"


def fetch_current_weather(lat, lon):
    """Appelle l'API Open-Meteo et renvoie le JSON de la réponse."""
    params = {
        "latitude": lat,
        "longitude": lon,
        "current_weather": "true",     # température, vent, code météo… à l'instant présent
        "timezone": "UTC",
    }
    r = requests.get(FORECAST_URL, params=params, timeout=10)
    r.raise_for_status()               # lève une erreur si code HTTP != 200
    return r.json()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("latitude", type=float)
    parser.add_argument("longitude", type=float)
    parser.add_argument("--interval", type=int, default=60, help="secondes entre deux appels")
    parser.add_argument("--once", action="store_true", help="un seul appel puis on s'arrête")
    args = parser.parse_args()

    producer = json_producer()
    while True:
        try:
            data = fetch_current_weather(args.latitude, args.longitude)
            producer.send(TOPIC, value=data)
            producer.flush()
            cw = data.get("current_weather", {})
            print(f"Envoyé -> {TOPIC} : {cw.get('time')} temp={cw.get('temperature')}°C "
                  f"vent={cw.get('windspeed')} km/h")
        except requests.RequestException as e:
            print("Erreur API, on réessaie au prochain tour :", e)
        if args.once:
            break
        time.sleep(args.interval)
    producer.close()


if __name__ == "__main__":
    main()
