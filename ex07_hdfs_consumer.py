
import argparse
import time
from collections import defaultdict

from common import city_dir, hdfs_append_lines, hdfs_client, json_consumer

parser = argparse.ArgumentParser()
parser.add_argument("--only-alerts", action="store_true")
parser.add_argument("--batch-size", type=int, default=20, help="écrire tous les N messages")
parser.add_argument("--flush-seconds", type=int, default=10, help="…ou toutes les N secondes")
args = parser.parse_args()

client = hdfs_client()

consumer = json_consumer("weather_transformed", group_id="hdfs-writer", from_beginning=True)

buffer = defaultdict(list)   
last_flush = time.time()


def flush():
    for path, records in buffer.items():
        hdfs_append_lines(client, path, records)
        print(f"  {len(records):>3} ligne(s) ajoutée(s) à {path}")
    buffer.clear()


print("Lecture de weather_transformed -> HDFS (Ctrl+C pour arrêter)")
try:
    while True:
       
        batch = consumer.poll(timeout_ms=1000)
        for _tp, messages in batch.items():
            for msg in messages:
                rec = msg.value
                is_alert = (rec.get("wind_alert_level") in ("level_1", "level_2")
                            or rec.get("heat_alert_level") in ("level_1", "level_2"))
                if args.only_alerts and not is_alert:
                    continue
                path = f"{city_dir(rec.get('country'), rec.get('city'))}/alerts.json"
                buffer[path].append(rec)
        n = sum(len(v) for v in buffer.values())
        if n >= args.batch_size or (n and time.time() - last_flush > args.flush_seconds):
            flush()
            last_flush = time.time()
except KeyboardInterrupt:
    flush()
finally:
    consumer.close()
