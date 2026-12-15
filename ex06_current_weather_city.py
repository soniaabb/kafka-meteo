
import argparse
import time

import requests

from common import json_producer
from ex03_current_weather import fetch_current_weather
from geocoding import geocode

TOPIC = "weather_stream"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("city")
    parser.add_argument("country")
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    place = geocode(args.city, args.country)
    print(f"{place['city']} ({place['country']}) -> lat={place['latitude']} lon={place['longitude']}")

    producer = json_producer()
    while True:
        try:
            data = fetch_current_weather(place["latitude"], place["longitude"])
            data.update({"city": place["city"], "country": place["country"],
                         "country_code": place["country_code"]})
            producer.send(TOPIC, key=place["city"], value=data)
            producer.flush()
            cw = data["current_weather"]
            print(f"Envoyé : {place['city']} {cw['time']} temp={cw['temperature']}°C "
                  f"vent={cw['windspeed']} km/h")
        except requests.RequestException as e:
            print("Erreur API :", e)
        if args.once:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
