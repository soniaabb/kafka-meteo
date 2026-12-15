
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)

import os

from common import KAFKA_BOOTSTRAP


def spark_session(app_name):
    
    spark = (SparkSession.builder
             .appName(app_name)
             .master(os.getenv("SPARK_MASTER", "local[2]"))
             .config("spark.sql.shuffle.partitions", "4")   
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_kafka_stream(spark, topic, starting="latest"):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", starting)
            .option("failOnDataLoss", "false")
            .load())



TRANSFORMED_SCHEMA = StructType([
    StructField("event_time", StringType()),
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("temperature", DoubleType()),
    StructField("windspeed", DoubleType()),
    StructField("winddirection", DoubleType()),
    StructField("weathercode", IntegerType()),
    StructField("wind_alert_level", StringType()),
    StructField("heat_alert_level", StringType()),
])


def parse_transformed(raw_df):
    
    return (raw_df
            .select(F.from_json(F.col("value").cast("string"), TRANSFORMED_SCHEMA).alias("d"))
            .select("d.*")
            .withColumn("event_time", F.to_timestamp("event_time")))


def wind_level_col(col):
    return (F.when(col.isNull(), None)
            .when(col < 10, "level_0")
            .when(col <= 20, "level_1")
            .otherwise("level_2"))


def heat_level_col(col):
    return (F.when(col.isNull(), None)
            .when(col < 25, "level_0")
            .when(col <= 35, "level_1")
            .otherwise("level_2"))


def read_history(spark):
    
    from common import HDFS_ROOT, HDFS_URI
    path = f"{HDFS_URI}{HDFS_ROOT}/*/*/weather_history_raw/history.json"
    return (spark.read.json(path)
            .withColumn("date", F.to_date("date"))
            .withColumn("year", F.year("date"))
            .withColumn("month", F.month("date")))


def rows_to_dicts(df):
   
    import datetime
    out = []
    for row in df.collect():
        d = row.asDict(recursive=True)
        for k, v in d.items():
            if isinstance(v, (datetime.date, datetime.datetime)):
                d[k] = v.isoformat()
        out.append(d)
    return out
