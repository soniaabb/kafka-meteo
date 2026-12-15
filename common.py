
import json
import os
import threading
import time


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")       
HDFS_WEB = os.getenv("HDFS_WEB", "http://namenode:9870")     
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:9000")       
HDFS_ROOT = "/hdfs-data"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/home/jovyan/work/checkpoints")


FORECAST_URL = os.getenv("FORECAST_URL", "https://api.open-meteo.com/v1/forecast")
GEOCODING_URL = os.getenv("GEOCODING_URL", "https://geocoding-api.open-meteo.com/v1/search")
ARCHIVE_URL = os.getenv("ARCHIVE_URL", "https://archive-api.open-meteo.com/v1/archive")



def json_producer():
    
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
    )


def json_consumer(topic, group_id=None, from_beginning=False, timeout_ms=None):
    
    from kafka import KafkaConsumer
    kwargs = {}
    if timeout_ms is not None:
        kwargs["consumer_timeout_ms"] = timeout_ms   
    return KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=group_id,
        auto_offset_reset="earliest" if from_beginning else "latest",
        value_deserializer=lambda b: _safe_json(b),
        **kwargs,
    )


def _safe_json(raw):
    try:
        return json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {"raw": raw.decode("utf-8", errors="replace")}



def hdfs_client():
    
    from hdfs import InsecureClient
    return InsecureClient(HDFS_WEB, user="root")


def city_dir(country, city):
    
    clean = lambda s: (s or "unknown").strip().replace(" ", "_").replace("/", "-")
    return f"{HDFS_ROOT}/{clean(country)}/{clean(city)}"


_HDFS_LOCK = threading.Lock()  

def hdfs_append_lines(client, path, records, retries=5):
   
    from hdfs.util import HdfsError
    if not records:
        return
    data = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records)
    with _HDFS_LOCK:
        for attempt in range(retries):
            try:
                if client.status(path, strict=False) is None:
                    client.write(path, data=data, encoding="utf-8")
                else:
                    client.write(path, data=data, encoding="utf-8", append=True)
                return
            except HdfsError as e:
                if attempt == retries - 1 or "lease" not in str(e).lower():
                    raise
                time.sleep(2 * (attempt + 1))


def hdfs_write_json(client, path, obj):
   
    client.write(path, data=json.dumps(obj, ensure_ascii=False, indent=2),
                 encoding="utf-8", overwrite=True)


def hdfs_read_json_lines(client, path):
    with client.read(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def hdfs_find(client, filename):
    
    found = []
    if client.status(HDFS_ROOT, strict=False) is None:
        return found
    for root, _dirs, files in client.walk(HDFS_ROOT):
        if filename in files:
            found.append(f"{root}/{filename}")
    return found


def wind_level(ms):
    if ms is None:
        return None
    return "level_0" if ms < 10 else ("level_1" if ms <= 20 else "level_2")


def heat_level(c):
    if c is None:
        return None
    return "level_0" if c < 25 else ("level_1" if c <= 35 else "level_2")


WMO_CODES = {
    0: "Ciel dégagé", 1: "Peu nuageux", 2: "Partiellement nuageux", 3: "Couvert",
    45: "Brouillard", 48: "Brouillard givrant", 51: "Bruine légère", 53: "Bruine",
    55: "Bruine dense", 56: "Bruine verglaçante", 57: "Bruine verglaçante dense",
    61: "Pluie faible", 63: "Pluie", 65: "Pluie forte", 66: "Pluie verglaçante",
    67: "Pluie verglaçante forte", 71: "Neige faible", 73: "Neige", 75: "Neige forte",
    77: "Grains de neige", 80: "Averses faibles", 81: "Averses", 82: "Averses violentes",
    85: "Averses de neige", 86: "Fortes averses de neige", 95: "Orage",
    96: "Orage avec grêle", 99: "Orage violent avec grêle",
}
