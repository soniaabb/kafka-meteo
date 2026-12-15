
import argparse
import json
from datetime import datetime

from common import json_consumer

parser = argparse.ArgumentParser(description="Affiche en temps réel les messages d'un topic Kafka")
parser.add_argument("topic", help="nom du topic à lire")
parser.add_argument("--from-beginning", action="store_true",
                    help="relire aussi les anciens messages (sinon : seulement les nouveaux)")
args = parser.parse_args()

consumer = json_consumer(args.topic, from_beginning=args.from_beginning)
print(f"En écoute sur le topic '{args.topic}'… (Ctrl+C pour arrêter)")

try:

    for msg in consumer:
        ts = datetime.fromtimestamp(msg.timestamp / 1000).strftime("%H:%M:%S")
        print(f"[{ts}] partition={msg.partition} offset={msg.offset} "
              f"key={msg.key.decode() if msg.key else None}")
        print("   ", json.dumps(msg.value, ensure_ascii=False))
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
