
import json

from pyspark.sql import functions as F

from common import city_dir, hdfs_client
from spark_common import (heat_level_col, read_history, rows_to_dicts,
                          spark_session, wind_level_col)

TEMP_RANGE = (-50, 60)
WIND_RANGE = (0, 60)

spark = spark_session("ex12_enrich_profile")
h = read_history(spark)
h = (h.withColumn("any_alert",
                  (wind_level_col(F.col("wind_speed_10m_max")).isin("level_1", "level_2") |
                   heat_level_col(F.col("temperature_2m_max")).isin("level_1", "level_2")).cast("int")))


bad_temp = ~F.col("temperature_2m_mean").between(*TEMP_RANGE)
bad_wind = ~F.col("wind_speed_10m_max").between(*WIND_RANGE)
print("Mesures journalières hors plage réaliste :",
      h.filter(bad_temp).count(), "(température) /", h.filter(bad_wind).count(), "(vent)")
h = (h.withColumn("temperature_2m_mean", F.when(bad_temp, None).otherwise(F.col("temperature_2m_mean")))
      .withColumn("wind_speed_10m_max", F.when(bad_wind, None).otherwise(F.col("wind_speed_10m_max"))))


def build_profile(df, keys):
    
    t, v = "temperature_2m_mean", "wind_speed_10m_max"
    return (df.groupBy(*keys).agg(
        F.count("*").alias("nb_days"),
        F.sum(F.col(t).isNull().cast("int")).alias("missing_temp_days"),
        F.sum(F.col(v).isNull().cast("int")).alias("missing_wind_days"),
        
        F.round(F.avg(t), 2).alias("temp_mean"),
        F.round(F.stddev(t), 2).alias("temp_std"),
        F.min(t).alias("temp_min"),
        F.max(t).alias("temp_max"),
        F.round(F.avg(v), 2).alias("wind_mean"),
        F.round(F.stddev(v), 2).alias("wind_std"),
        F.min(v).alias("wind_min"),
        F.max(v).alias("wind_max"),
        
        F.percentile_approx(t, [0.25, 0.5, 0.75]).alias("temp_q"),
        F.percentile_approx(v, [0.25, 0.5, 0.75]).alias("wind_q"),
        F.round(F.avg("any_alert"), 3).alias("alert_probability"),
    )
    .withColumn("temp_q25", F.col("temp_q")[0]).withColumn("temp_median", F.col("temp_q")[1])
    .withColumn("temp_q75", F.col("temp_q")[2])
    .withColumn("wind_q25", F.col("wind_q")[0]).withColumn("wind_median", F.col("wind_q")[1])
    .withColumn("wind_q75", F.col("wind_q")[2])
    .drop("temp_q", "wind_q"))


def validate(profile, keys_without_month):
   
    months = (profile.groupBy(*keys_without_month)
              .agg(F.countDistinct("month").alias("nb_months"),
                   F.sort_array(F.collect_set("month")).alias("months_present")))
    p = profile.join(months, keys_without_month)
    issues = F.array_compact(F.array(
        F.when(F.col("nb_months") < 12, F.lit("profil incomplet (< 12 mois)")),
        F.when(F.col("temp_mean").isNull(), F.lit("température moyenne manquante")),
        F.when(F.col("wind_mean").isNull(), F.lit("vent moyen manquant")),
        F.when(F.col("missing_temp_days") > 0, F.lit("jours sans température")),
        F.when(F.col("missing_wind_days") > 0, F.lit("jours sans vent")),
    ))
    return (p.withColumn("issues", issues)
             .withColumn("is_valid", F.size("issues") == 0)
             .drop("months_present"))


per_year = validate(build_profile(h, ["country", "city", "year", "month"]),
                    ["country", "city", "year"])
all_years = validate(build_profile(h, ["country", "city", "month"]), ["country", "city"])

print("\nContrôle de complétude par ville et par année :")
(per_year.groupBy("country", "city", "year")
 .agg(F.max("nb_months").alias("nb_months"),
      F.sum((~F.col("is_valid")).cast("int")).alias("mois_avec_probleme"))
 .orderBy("country", "city", "year").show(50, truncate=False))
all_years.orderBy("country", "city", "month").select(
    "city", "month", "temp_mean", "temp_std", "temp_min", "temp_q25", "temp_median",
    "temp_q75", "temp_max", "wind_mean", "wind_std", "alert_probability", "is_valid").show(24)


client = hdfs_client()


def save(rows, sub):
    groups = {}
    for r in rows:
        groups.setdefault((r["country"], r["city"], r.get("year", "all_years")), []).append(r)
    for (country, city, year), rs in sorted(groups.items()):
        rs.sort(key=lambda r: r["month"])
        path = f"{city_dir(country, city)}/{sub}/{year}/profile.json"
        client.write(path, data="".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rs),
                     encoding="utf-8", overwrite=True)
        print("écrit :", path)


save(rows_to_dicts(per_year), "seasonal_profile_enriched")
save(rows_to_dicts(all_years), "seasonal_profile_enriched")
spark.stop()
