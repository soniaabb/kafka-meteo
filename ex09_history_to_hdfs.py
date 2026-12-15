"""
Exercice 9 (2/2) – Lire le topic weather_history_raw et sauvegarder dans HDFS :
    /hdfs-data/{country}/{city}/weather_history_raw/history.json   (JSON Lines)

On relit le topic depuis le début et on s'arrête quand il n'y a plus de message
pendant 10 s (c'est un chargement "batch", pas un flux continu).

    python ex09_history_to_hdfs.py
"""
from collections import defaultdict

import json

from common import city_dir, hdfs_client, json_consumer

client = hdfs_client()
consumer = json_consumer("weather_history_raw", from_beginning=True, timeout_ms=10000)

# On regroupe par ville ; dict date -> mesure pour éliminer d'éventuels doublons
by_city = defaultdict(dict)
for msg in consumer:
    rec = msg.value
    by_city[(rec["country"], rec["city"])][rec["date"]] = rec
consumer.close()

for (country, city), days in by_city.items():
    path = f"{city_dir(country, city)}/weather_history_raw/history.json"
    lines = "".join(json.dumps(days[d], ensure_ascii=False) + "\n"
                    for d in sorted(days))
    client.write(path, data=lines, encoding="utf-8", overwrite=True)
    print(f"{city} : {len(days)} jours écrits dans {path}")
