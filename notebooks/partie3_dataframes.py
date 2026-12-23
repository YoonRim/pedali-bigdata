# %% [markdown]
# # Pedali.ma - Partie 3 : Spark SQL et DataFrames
# Rim BRIDILA & Abdellah ELOUALI. Prérequis : `trips_history.jsonl` (bronze/history) et `stations.json` (lake/reference).

# %%
from pyspark.sql import functions as F
from pyspark.sql.functions import col, broadcast, udf, when
from pyspark.sql.types import StringType
from common import (get_spark, read_stations, bench, stages_of, save_results, load_results,
                    TRIPS_SCHEMA, HISTORY, SILVER_HISTORY)

spark = get_spark("Pedali-Partie3")
sc = spark.sparkContext
results = {}

# %% [markdown]
# ## 1. Lecture avec schéma explicite (StructType, sans inférence)

# %%
trips = spark.read.schema(TRIPS_SCHEMA).json(HISTORY)
stations = read_stations(spark)
trips.printSchema(); stations.printSchema()
print("Trajets :", trips.count(), "| Stations :", stations.count())
stations.show(3, truncate=False)

# %% [markdown]
# ## 2. Chiffre d'affaires par ville : API DataFrame puis SQL

# %%
ended = trips.filter(col("status") == "ENDED")

def revenue_df():
    return (trips.filter(col("status") == "ENDED").groupBy("city")
            .agg(F.round(F.sum("price_mad"), 2).alias("ca_mad")).orderBy("city").collect())

trips.createOrReplaceTempView("trips")

def revenue_sql():
    return spark.sql("""SELECT city, ROUND(SUM(price_mad), 2) AS ca_mad
                        FROM trips WHERE status = 'ENDED' GROUP BY city ORDER BY city""").collect()

sc.setJobGroup("ca_df", "DataFrame - CA par ville")
rev_df, results["revenue_df_s"] = bench(revenue_df)
results["stages_revenue_df"] = stages_of(sc, "ca_df")
rev_sql, results["revenue_sql_s"] = bench(revenue_sql)
print("DataFrame :", [(r.city, r.ca_mad) for r in rev_df], f"-> {results['revenue_df_s']} s")
print("SQL       :", [(r.city, r.ca_mad) for r in rev_sql], f"-> {results['revenue_sql_s']} s")
assert [tuple(r) for r in rev_df] == [tuple(r) for r in rev_sql]
p2 = load_results("partie2")
print("Rappel RDD (Partie 2) :", p2.get("revenue_rdd_s"), "s")
results["revenue_rdd_s"] = p2.get("revenue_rdd_s")

# %% [markdown]
# ## 3. Jointure trajets terminés x stations (station de départ) : trajets et CA par zone et par ville

# %%
t, s = ended.alias("t"), stations.alias("s")
zone_kpi = (t.join(s, col("t.start_station") == col("s.station_id"), "inner")
             .groupBy(col("t.city").alias("city"), col("s.zone_type").alias("zone_type"))
             .agg(F.count("*").alias("nb_trajets"), F.round(F.sum("t.price_mad"), 2).alias("ca_mad"))
             .orderBy("city", col("ca_mad").desc()))
zone_kpi.show(30, truncate=False)
results["zone_kpi"] = [list(r) for r in zone_kpi.collect()]

# %% [markdown]
# ## 4. UDF `trip_band` vs `when/otherwise`

# %%
def _band(d):
    if d is None: return None
    if d < 600: return "court"          # < 10 min
    if d <= 1800: return "moyen"        # 10 à 30 min
    return "long"                       # > 30 min

trip_band = udf(_band, StringType())    # UDF Python : opaque pour Catalyst
spark.udf.register("trip_band", _band, StringType())

band_native = (when(col("duration_s").isNull(), None)
               .when(col("duration_s") < 600, "court")
               .when(col("duration_s") <= 1800, "moyen")
               .otherwise("long"))

def with_udf():
    return ended.withColumn("band", trip_band("duration_s")).groupBy("band").count().orderBy("band").collect()

def without_udf():
    return ended.withColumn("band", band_native).groupBy("band").count().orderBy("band").collect()

r_udf, results["udf_s"] = bench(with_udf)
r_nat, results["when_s"] = bench(without_udf)
assert [tuple(r) for r in r_udf] == [tuple(r) for r in r_nat]
print("Répartition :", [(r.band, r["count"]) for r in r_nat])
print(f"UDF Python : {results['udf_s']} s | when/otherwise : {results['when_s']} s")

# %% [markdown]
# ## 5. Silver : nettoyage, dédoublonnage, enrichissement -> Parquet partitionné par `city`

# %%
st_small = stations.select(col("station_id").alias("start_station"), "district", "zone_type")
silver = (trips.dropna(subset=["trip_id", "status", "city"])
               .dropDuplicates(["trip_id", "status"])
               .join(broadcast(st_small), "start_station", "left")
               .withColumn("trip_band", band_native)
               .withColumn("event_date", F.to_date("event_time")))
silver.write.mode("overwrite").partitionBy("city").parquet(SILVER_HISTORY)
chk = spark.read.parquet(SILVER_HISTORY)
results["silver_rows"], results["raw_rows"] = chk.count(), trips.count()
print(f"Silver : {results['silver_rows']} lignes (brut : {results['raw_rows']}) -> {SILVER_HISTORY}")
chk.groupBy("city").count().show()

# %% [markdown]
# ## 6. Plans d'exécution : explain(True)

# %%
def join_query():
    # nouveau DataFrame à chaque appel : le plan physique d'un DataFrame est mis en cache au premier explain()
    return (trips.filter(col("status") == "ENDED")
            .join(stations, col("start_station") == col("station_id"), "inner")
            .groupBy(trips.city, stations.zone_type).agg(F.sum("price_mad").alias("ca")))

print("===== Jointure, seuil de broadcast par défaut (stations ~ quelques Ko) =====")
join_query().explain(True)

# %%
# Comparaison : sans broadcast, Catalyst choisit un SortMergeJoin (AQE désactivé pour voir le plan initial)
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
print("===== Même jointure, broadcast désactivé =====")
join_query().explain(True)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
spark.conf.set("spark.sql.adaptive.enabled", "true")

# %% [markdown]
# ## 6 bis. UDF vs when/otherwise sur un volume plus grand (x40) : l'écart n'est visible qu'à grande échelle

# %%
big = ended.crossJoin(spark.range(40).withColumnRenamed("id", "k")).cache()
results["big_rows"] = big.count()

def big_udf():
    return big.withColumn("band", trip_band("duration_s")).groupBy("band").count().orderBy("band").collect()

def big_native():
    return big.withColumn("band", band_native).groupBy("band").count().orderBy("band").collect()

_, results["udf_big_s"] = bench(big_udf)
_, results["when_big_s"] = bench(big_native)
print(f"{results['big_rows']} lignes : UDF {results['udf_big_s']} s | when/otherwise {results['when_big_s']} s")
big.unpersist()

# %% [markdown]
# ## 7. Données pour la comparaison RDD / DataFrame (reprises dans le rapport)

# %%
print(f"CA par ville : RDD {results['revenue_rdd_s']} s | DataFrame {results['revenue_df_s']} s | SQL {results['revenue_sql_s']} s")
print(f"trip_band    : UDF {results['udf_s']} s | when/otherwise {results['when_s']} s (x40 : {results['udf_big_s']} s | {results['when_big_s']} s)")
save_results("partie3", results)
print("Spark UI : http://localhost:4040 | Parquet : console MinIO > lake > silver > trips_history")
