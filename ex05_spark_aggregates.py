
import argparse

from pyspark.sql import functions as F

from spark_common import parse_transformed, read_kafka_stream, spark_session

parser = argparse.ArgumentParser()
parser.add_argument("--window", default="5 minutes")
parser.add_argument("--slide", default="1 minute")
args = parser.parse_args()

spark = spark_session("ex05_weather_aggregates")
df = parse_transformed(read_kafka_stream(spark, "weather_transformed", starting="earliest"))


df = df.withWatermark("event_time", "10 minutes")
win = F.window("event_time", args.window, args.slide)


alerts = df.select(
    "event_time", "city", "country",
    F.explode(F.array(
        F.struct(F.lit("wind").alias("alert_type"), F.col("wind_alert_level").alias("level")),
        F.struct(F.lit("heat").alias("alert_type"), F.col("heat_alert_level").alias("level")),
    )).alias("a")).select("event_time", "city", "country", "a.*")
real_alerts = alerts.filter(F.col("level").isin("level_1", "level_2"))


by_type = (real_alerts.groupBy(win, "alert_type", "level")
           .agg(F.count("*").alias("nb_alertes")))


temp_stats = (df.groupBy(win, "country", "city")
              .agg(F.count("*").alias("nb_mesures"),
                   F.round(F.avg("temperature"), 2).alias("temp_moy"),
                   F.min("temperature").alias("temp_min"),
                   F.max("temperature").alias("temp_max")))


by_city = (real_alerts.groupBy(win, "country", "city")
           .agg(F.count("*").alias("nb_alertes_total")))


def show(df_agg, name):

    return (df_agg.writeStream
            .outputMode("update")
            .format("console")
            .option("truncate", "false")
            .queryName(name)
            .trigger(processingTime="10 seconds")
            .start())


show(by_type, "alertes_par_type")
show(temp_stats, "stats_temperature")
show(by_city, "alertes_par_ville")
spark.streams.awaitAnyTermination()
