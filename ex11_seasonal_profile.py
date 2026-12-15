
import json

from pyspark.sql import functions as F

from common import city_dir, hdfs_client
from spark_common import (heat_level_col, read_history, rows_to_dicts,
                          spark_session, wind_level_col)

spark = spark_session("ex11_seasonal_profile")
h = read_history(spark)

# Niveaux d'alerte de chaque jour, puis 1 si le jour a au moins une vraie alerte
days = (h.withColumn("wind_level", wind_level_col(F.col("wind_speed_10m_max")))
         .withColumn("heat_level", heat_level_col(F.col("temperature_2m_max")))
         .withColumn("wind_alert", F.col("wind_level").isin("level_1", "level_2").cast("int"))
         .withColumn("heat_alert", F.col("heat_level").isin("level_1", "level_2").cast("int"))
         .withColumn("any_alert", F.greatest("wind_alert", "heat_alert")))

profile = (days.groupBy("country", "city", "month")
           .agg(F.count("*").alias("nb_days"),
                F.round(F.avg("temperature_2m_mean"), 2).alias("temp_mean"),
                F.round(F.avg("wind_speed_10m_max"), 2).alias("wind_mean"),
                # moyenne d'une colonne 0/1 = proportion = probabilité
                F.round(F.avg("any_alert"), 3).alias("alert_probability"),
                F.round(F.avg("wind_alert"), 3).alias("wind_alert_probability"),
                F.round(F.avg("heat_alert"), 3).alias("heat_alert_probability"))
           .orderBy("country", "city", "month"))
profile.show(24, truncate=False)

client = hdfs_client()
rows = rows_to_dicts(profile)
for (country, city) in sorted({(r["country"], r["city"]) for r in rows}):
    lines = "".join(json.dumps(r, ensure_ascii=False) + "\n"
                    for r in rows if (r["country"], r["city"]) == (country, city))
    path = f"{city_dir(country, city)}/seasonal_profile/profile.json"
    client.write(path, data=lines, encoding="utf-8", overwrite=True)
    print("Profil saisonnier écrit dans", path)
spark.stop()
