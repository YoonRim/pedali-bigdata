# %% [markdown]
# # Pedali.ma - Partie 2 : traitement batch avec SparkCore (RDD)
# Rim BRIDILA & Abdellah ELOUALI. Prérequis : `trips_history.jsonl` dans `lake/bronze/history/`.

# %%
import json
from operator import add
from common import get_spark, HISTORY, bench, stages_of, save_results

spark = get_spark("Pedali-Partie2")
sc = spark.sparkContext
results = {}

# %% [markdown]
# ## 1. Chargement et parsing (transformations lazy)

# %%
raw = sc.textFile(HISTORY)

def parse(line):
    try:
        return json.loads(line)
    except ValueError:        # ligne corrompue : ignorée
        return None

trips = raw.map(parse).filter(lambda t: t is not None)
print("Partitions du RDD :", raw.getNumPartitions())

# %% [markdown]
# ## 2. Trajets terminés uniquement (filter)

# %%
ended = trips.filter(lambda t: t["status"] == "ENDED")

# %% [markdown]
# ## 3. Chiffre d'affaires total par ville (map + reduceByKey)

# %%
revenue = (ended.map(lambda t: (t["city"], t["price_mad"] or 0.0))
                .reduceByKey(add))

sc.setJobGroup("ca_ville", "RDD - chiffre d'affaires par ville")
rev, secs = bench(lambda: sorted(revenue.collect()))
results["revenue_by_city"] = [[c, round(v, 2)] for c, v in rev]
results["revenue_rdd_s"] = secs
results["stages_revenue"] = stages_of(sc, "ca_ville")
print("Chiffre d'affaires (MAD) par ville :")
for c, v in rev: print(f"  {c:<12} {v:>12,.2f}")
print(f"Temps (médiane de 3 exécutions) : {secs} s | stages : {results['stages_revenue']}")

# %% [markdown]
# ## 4. Durée moyenne par ville et type de véhicule (aggregateByKey : somme et nombre en un passage)

# %%
avg_duration = (ended.filter(lambda t: t["duration_s"] is not None)
    .map(lambda t: ((t["city"], t["vehicle_type"]), t["duration_s"]))
    .aggregateByKey((0, 0),
                    lambda acc, d: (acc[0] + d, acc[1] + 1),      # fusion dans une partition
                    lambda a, b: (a[0] + b[0], a[1] + b[1]))      # fusion entre partitions
    .mapValues(lambda s: s[0] / s[1]))

sc.setJobGroup("duree_moy", "RDD - durée moyenne par ville et type")
avg, secs = bench(lambda: sorted(avg_duration.collect()))
results["avg_duration"] = [[k[0], k[1], round(v, 1)] for k, v in avg]
results["avg_rdd_s"] = secs
results["stages_avg"] = stages_of(sc, "duree_moy")
print("Durée moyenne (s) par (ville, type de véhicule) :")
for (c, vt), v in avg: print(f"  {c:<12} {vt:<8} {v:>8.1f}")
print(f"Temps : {secs} s | stages : {results['stages_avg']}")

# %% [markdown]
# ## 5. Top 5 des stations de départ (trajets terminés)

# %%
top5_rdd = (ended.map(lambda t: (t["start_station"], 1)).reduceByKey(add)
                 .takeOrdered(5, key=lambda kv: (-kv[1], kv[0])))     # action
results["top5_start_stations"] = top5_rdd
for s, n in top5_rdd: print(f"  {s}  {n} trajets")

# %% [markdown]
# ## 6. Lineage et nature des opérations

# %%
print(avg_duration.toDebugString().decode("utf-8"))
print("""
Transformations (lazy) : map, filter, reduceByKey, aggregateByKey, mapValues, textFile (définition du RDD)
Actions (déclenchent un job) : collect, count, takeOrdered
""")

# %% [markdown]
# ## Observation complémentaire : doublons dans l'historique (~2 %)

# %%
n_ended = ended.count()
n_distinct = ended.map(lambda t: t["trip_id"]).distinct().count()
results["ended_events"], results["ended_distinct_trips"] = n_ended, n_distinct
print(f"Événements ENDED : {n_ended} | trajets distincts : {n_distinct} -> {n_ended - n_distinct} doublons")
print("(La Partie 2 suit l'énoncé et ne les retire pas ; ils sont supprimés en Partie 3 (Silver) et Partie 5.)")

# %%
save_results("partie2", results)
print("Spark UI du Driver : http://localhost:4040 (onglets Jobs, Stages, DAG Visualization) -> captures")
