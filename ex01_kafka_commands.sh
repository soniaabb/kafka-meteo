
set -e
KAFKA="docker compose exec -T kafka /opt/kafka/bin"


$KAFKA/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic weather_stream --partitions 3 --replication-factor 1


for t in weather_transformed weather_anomalies weather_history_raw weather_records; do
  $KAFKA/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists \
      --topic $t --partitions 3 --replication-factor 1
done

$KAFKA/kafka-topics.sh --bootstrap-server kafka:9092 --list
$KAFKA/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic weather_stream


echo '{"msg": "Hello Kafka"}' | $KAFKA/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic weather_stream


$KAFKA/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
    --topic weather_stream --from-beginning --timeout-ms 5000 || true
