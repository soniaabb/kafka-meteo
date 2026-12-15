
from common import KAFKA_BOOTSTRAP, json_producer

TOPIC = "weather_stream"

producer = json_producer()
message = {"msg": "Hello Kafka"}


metadata = producer.send(TOPIC, value=message).get(timeout=10)
print(f"Message envoyé sur {KAFKA_BOOTSTRAP} -> topic={metadata.topic} "
      f"partition={metadata.partition} offset={metadata.offset}")

producer.flush()  
producer.close()
