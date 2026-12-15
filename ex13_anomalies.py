
import argparse

from pyspark.sql import functions as F

from common import (CHECKPOINT_DIR, HDFS_ROOT, HDFS_URI, KAFKA_BOOTSTRAP, city_dir,
                    hdfs_append_lines, hdfs_client)
from spark_common import parse_transformed, read_kafka_stream, spark_session

TEMP_THRESHOLD = 5.0     
WIND_N_STD = 2.0          
FREQ_THRESHOLD = 0.3      
FREQ_MIN_MEASURES = 3     

parser = argparse.ArgumentParser()
parser.add_argument("--freq-window", default="1 hour", help="fenêtre pour la fréquence d'alertes")
parser.add_argument("--watermark", default="15 minutes", help="retard toléré avant de clore une fenêtre")
args = parser.parse_args()

spark = spark_session("ex13_anomalies")


profiles = (spark.read.json(f"{HDFS_URI}{HDFS_ROOT}/*/*/seasonal_profile_enriched/all_years/profile.json")
            .select("country", "city", "month", "temp_mean", "temp_std",
                    "wind_mean", "wind_std", "alert_probability")
            .cache())
print("Profils de référence chargés :", profiles.count(), "lignes (ville x mois)")


stream = (parse_transformed(read_kafka_stream(spark, "weather_transformed", starting="earliest"))
          .withColumn("month", F.month("event_time")))


joined = stream.join(profiles, ["country", "city", "month"], "inner")

ANOMALY_COLS = ["city", "country", "event_time", "variable", "observed_value",
                "expected_value", "is_anomaly", "anomaly_type", "threshold"]

temp_anom = (joined
    .withColumn("diff", F.col("temperature") - F.col("temp_mean"))
    .filter(F.abs("diff") > TEMP_THRESHOLD)
    .select("city", "country", "event_time",
            F.lit("temperature").alias("variable"),
            F.col("temperature").alias("observed_value"),
            F.col("temp_mean").alias("expected_value"),
            F.lit(True).alias("is_anomaly"),
            F.when(F.col("diff") > 0, "heat_wave").otherwise("cold_wave").alias("anomaly_type"),
            F.lit(f"±{TEMP_THRESHOLD} °C").alias("threshold")))


wind_limit = F.col("wind_mean") + WIND_N_STD * F.coalesce(F.col("wind_std"), F.lit(0.0))
wind_anom = (joined
    .filter(F.col("windspeed") > wind_limit)
    .select("city", "country", "event_time",
            F.lit("windspeed").alias("variable"),
            F.col("windspeed").alias("observed_value"),
            F.col("wind_mean").alias("expected_value"),
            F.lit(True).alias("is_anomaly"),
            F.lit("wind_storm").alias("anomaly_type"),
            F.format_string("> %.2f m/s (moyenne + 2 std)", wind_limit).alias("threshold")))

record_anomalies = temp_anom.unionByName(wind_anom)


is_alert = (F.col("wind_alert_level").isin("level_1", "level_2") |
            F.col("heat_alert_level").isin("level_1", "level_2")).cast("int")
freq = (stream.withWatermark("event_time", args.watermark)
        .groupBy(F.window("event_time", args.freq_window), "country", "city")
        .agg(F.count("*").alias("n"), F.avg(is_alert).alias("observed_rate")))


def publish(df, batch_id):
    
    if df.rdd.isEmpty():
        return
    out = df.withColumn("event_time", F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    (out.select(F.col("city").alias("key"), F.to_json(F.struct(*out.columns)).alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", "weather_anomalies").save())

   
    client = hdfs_client()
    groups = {}
    for r in out.collect():
        d = r.asDict()
        y, m = d["event_time"][:4], d["event_time"][5:7]
        groups.setdefault(f"{city_dir(d['country'], d['city'])}/anomalies/{y}/{m}/anomalies.json",
                          []).append(d)
    for path, recs in groups.items():
        hdfs_append_lines(client, path, recs)
        for r in recs:
            print(f"[batch {batch_id}] ANOMALIE {r['anomaly_type']:<22} {r['city']:<10} "
                  f"{r['variable']}: observé={r['observed_value']} attendu={r['expected_value']}")


def publish_freq(df, batch_id):
    
    if df.rdd.isEmpty():
        return
    w = (df.withColumn("event_time", F.col("window.start"))
           .withColumn("month", F.month("event_time"))
           .join(profiles, ["country", "city", "month"])
           .withColumn("gap", F.col("observed_rate") - F.col("alert_probability"))
           .filter((F.col("n") >= FREQ_MIN_MEASURES) & (F.abs("gap") > FREQ_THRESHOLD))
           .select("city", "country", "event_time",
                   F.lit("alert_rate").alias("variable"),
                   F.round("observed_rate", 3).alias("observed_value"),
                   F.col("alert_probability").alias("expected_value"),
                   F.lit(True).alias("is_anomaly"),
                   F.when(F.col("gap") > 0, "alert_frequency_high")
                    .otherwise("alert_frequency_low").alias("anomaly_type"),
                   F.lit(f"±{FREQ_THRESHOLD} sur {args.freq_window}").alias("threshold")))
    publish(w, batch_id)


(record_anomalies.writeStream.foreachBatch(publish)
 .option("checkpointLocation", f"{CHECKPOINT_DIR}/ex13_records")
 .trigger(processingTime="10 seconds").start())

(freq.writeStream.outputMode("append").foreachBatch(publish_freq)
 .option("checkpointLocation", f"{CHECKPOINT_DIR}/ex13_frequency")
 .trigger(processingTime="30 seconds").start())

spark.streams.awaitAnyTermination()
