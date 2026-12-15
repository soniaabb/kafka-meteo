
import requests

from common import GEOCODING_URL


def _search(city, language):
    params = {"name": city, "count": 20, "language": language, "format": "json"}
    r = requests.get(GEOCODING_URL, params=params, timeout=10)
    r.raise_for_status()
    return r.json().get("results") or []


def geocode(city, country):
   
    wanted = country.strip().lower()
    
    for language in ("fr", "en"):
        for res in _search(city, language):     
            if wanted in (str(res.get("country", "")).lower(),
                          str(res.get("country_code", "")).lower()):
                return {
                    "city": res["name"],
                    "country": res.get("country", country),
                    "country_code": res.get("country_code"),
                    "latitude": res["latitude"],
                    "longitude": res["longitude"],
                }
    raise ValueError(f"Ville introuvable : {city} ({country})")
