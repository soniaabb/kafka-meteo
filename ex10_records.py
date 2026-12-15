
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import city_dir, hdfs_client, hdfs_write_json, json_producer
from spark_common import read_history, rows_to_dicts, spark_session

spark = spark_session("ex10_records")
h = read_history(spark).cache()
city = ["country", "city"]


def top1(df, order_col, alias_value, alias_date, ascending=False):
    
    order = F.col(order_col).asc() if ascending else F.col(order_col).desc()
    w = Window.partitionBy(*city).orderBy(order)
    return (df.filter(F.col(order_col).isNotNull())
              .withColumn("rk", F.row_number().over(w)).filter("rk = 1")
              .select(*city, F.col(order_col).alias(alias_value), F.col("date").alias(alias_date)))


hottest = top1(h, "temperature_2m_max", "hottest_temp", "hottest_day")
coldest = top1(h, "temperature_2m_min", "coldest_temp", "coldest_day", ascending=True)
gust = top1(h, "wind_gusts_10m_max", "max_gust_ms", "max_gust_day")


monthly_rain = (h.groupBy(*city, "year", "month")
                 .agg(F.round(F.sum("precipitation_sum"), 1).alias("rain_mm"))
                 .withColumn("ym", F.format_string("%d-%02d", "year", "month")))
w = Window.partitionBy(*city).orderBy(F.col("rain_mm").desc())
rainiest_month = (monthly_rain.withColumn("rk", F.row_number().over(w)).filter("rk = 1")
                  .select(*city, F.col("ym").alias("rainiest_month"),
                          F.col("rain_mm").alias("rainiest_month_mm")))


w7 = Window.partitionBy(*city).orderBy("date").rowsBetween(-6, 0)
rain7 = h.withColumn("rain_7d", F.round(F.sum("precipitation_sum").over(w7), 1))
rainiest_week = (top1(rain7, "rain_7d", "rainiest_7d_mm", "rainiest_7d_end")
                 .withColumn("rainiest_7d_start", F.date_sub("rainiest_7d_end", 6)))

period = h.groupBy(*city).agg(F.min("date").alias("period_start"),
                              F.max("date").alias("period_end"))

records = (period.join(hottest, city).join(coldest, city).join(gust, city)
                 .join(rainiest_month, city).join(rainiest_week, city))
records.show(truncate=False, vertical=True)

producer = json_producer()
client = hdfs_client()
for rec in rows_to_dicts(records):
    producer.send("weather_records", key=rec["city"], value=rec)
    path = f"{city_dir(rec['country'], rec['city'])}/weather_records/records.json"
    hdfs_write_json(client, path, rec)
    print("Records envoyés dans Kafka (weather_records) et écrits dans", path)
producer.flush()
spark.stop()
