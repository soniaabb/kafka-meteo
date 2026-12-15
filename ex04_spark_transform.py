
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)

from common import CHECKPOINT_DIR, KAFKA_BOOTSTRAP
from spark_common import (heat_level_col, read_kafka_stream, spark_session,
                          wind_level_col)


CURRENT = StructType([
    StructField("time", StringType()),
    StructField("temperature", DoubleType()),    
    StructField("windspeed", DoubleType()),      
    StructField("winddirection", DoubleType()),
    StructField("weathercode", IntegerType()),
    StructField("is_day", IntegerType()),
])
SCHEMA = StructType([
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("current_weather", CURRENT),
])

spark = spark_session("ex04_weather_transform")

raw = read_kafka_stream(spark, "weather_stream", starting="earliest")

parsed = (raw
          .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"))
          .select("d.*")
         
          .filter(F.col("current_weather").isNotNull()))

transformed = (parsed
    .withColumn("event_time",
                F.to_timestamp("current_weather.time", "yyyy-MM-dd'T'HH:mm"))
    .withColumn("temperature", F.col("current_weather.temperature"))
    
    .withColumn("windspeed", F.round(F.col("current_weather.windspeed") / 3.6, 2))
    .withColumn("winddirection", F.col("current_weather.winddirection"))
    .withColumn("weathercode", F.col("current_weather.weathercode"))
    .withColumn("wind_alert_level", wind_level_col(F.col("windspeed")))
    .withColumn("heat_alert_level", heat_level_col(F.col("temperature")))
    .withColumn("city", F.coalesce("city", F.lit("unknown")))
    .withColumn("country", F.coalesce("country", F.lit("unknown")))
    .select("event_time", "city", "country", "latitude", "longitude",
            "temperature", "windspeed", "winddirection", "weathercode",
            "wind_alert_level", "heat_alert_level"))


out = transformed.select(
    F.col("city").alias("key"),
    F.to_json(F.struct(
        F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_time"),
        *[c for c in transformed.columns if c != "event_time"]
    )).alias("value"))

query = (out.writeStream
         .format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
         .option("topic", "weather_transformed")
         
         .option("checkpointLocation", f"{CHECKPOINT_DIR}/ex04")
         .outputMode("append")
         .start())


console = (transformed.writeStream.format("console")
           .option("truncate", "false").outputMode("append").start())

spark.streams.awaitAnyTermination()
