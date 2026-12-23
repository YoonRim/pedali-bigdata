# %% [markdown]
# # Pedali.ma - Partie 4 : Structured Streaming depuis Kafka
# Rim BRIDILA & Abdellah ELOUALI.
# Prérequis : producteur lancé  ->  `python3 /workspace/producer/producer.py --mode kafka --rate 20`
# Lancement : `docker exec -it jupyter python3 /workspace/notebooks/partie4_streaming.py --duration 180`
# Une seule application Spark, cinq requêtes streaming qui tournent en parallèle.

# %%
import argparse
from pyspark.sql import functions as F
from common import (get_spark, read_raw_stream, parse_events, BRONZE_RAW, CKPT, delete_path, list_files,
                    make_listener, summarize_progress, run_queries, save_results)

ap = argparse.ArgumentParser()
ap.add_argument("--duration", type=int, default=180, help="durée d'exécution en secondes")
ap.add_argument("--starting", default="earliest", choices=["earliest", "latest"])
ap.add_argument("--reset", action="store_true", help="supprime les checkpoints et le Bronze avant de démarrer")
args = ap.parse_known_args()[0]

spark = get_spark("Pedali-Partie4")
if args.reset:
    for p in (BRONZE_RAW, f"{CKPT}/part4_console", f"{CKPT}/part4_bronze", f"{CKPT}/part4_counts",
              f"{CKPT}/part4_window", f"{CKPT}/part4_late"):
        delete_path(spark, p)

# %% [markdown]
# ## 1-2. Source Kafka -> colonnes typées (from_json + schéma de la Partie 3)
# `readStream` définit une **table infinie** : chaque événement Kafka devient une ligne ajoutée à une table non bornée.

# %%
raw = read_raw_stream(spark, args.starting)           # key, value (binaire), topic, partition, offset, timestamp
events = parse_events(raw)                            # from_json(value, TRIPS_SCHEMA)
events.printSchema()

# %% [markdown]
# ## 3. Flux brut dans un sink console (append)

# %%
q_console = (events.select("trip_id", "status", "city", "vehicle_type", "event_time", "kafka_partition", "kafka_offset")
             .writeStream.queryName("console_raw").outputMode("append").format("console")
             .option("truncate", "false").option("numRows", 8)
             .option("checkpointLocation", f"{CKPT}/part4_console")
             .trigger(processingTime="10 seconds").start())

# %% [markdown]
# ## 4. Bronze : le JSON brut, tel que lu dans Kafka, dans lake/bronze/trips_raw/ (checkpoint dédié)
# On conserve la charge utile **non transformée** (`value`) avec ses métadonnées Kafka (partition, offset, timestamp)
# pour pouvoir tout rejouer ou auditer.

# %%
bronze = raw.select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                    "topic", "partition", "offset", F.date_format("timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("kafka_ts"))
q_bronze = (bronze.writeStream.queryName("bronze_raw").format("json").outputMode("append")
            .option("path", BRONZE_RAW).option("checkpointLocation", f"{CKPT}/part4_bronze")
            .trigger(processingTime="10 seconds").start())

# %% [markdown]
# ## 5. Nombre de trajets (événements) par ville et par statut, en mode `complete`
# L'agrégat complet est réaffiché à chaque micro-batch : l'état grossit avec le nombre de groupes (ici 4 villes x 5 statuts).

# %%
counts = events.groupBy("city", "status").count().orderBy("city", "status")
q_counts = (counts.writeStream.queryName("counts_city_status").outputMode("complete").format("console")
            .option("truncate", "false").option("numRows", 30).option("checkpointLocation", f"{CKPT}/part4_counts")
            .trigger(processingTime="10 seconds").start())

# %% [markdown]
# ## 6. Watermark de 10 minutes sur event_time + fenêtre de 10 minutes
# watermark = max(event_time vu) - 10 min. Une fenêtre est finalisée (et son état purgé) dès que watermark >= fin de fenêtre.
# Un événement est **accepté** tant que sa fenêtre est encore ouverte, **ignoré** sinon. Le moniteur ci-dessous journalise ces cas
# (en particulier les événements `T-LATE-*` envoyés exprès par le producer : -15 min, -5 min et -25 min).

# %%
windowed = (events.withWatermark("event_time", "10 minutes")
            .groupBy(F.window("event_time", "10 minutes").alias("fenetre"), "city").count())
q_window = (windowed.select(F.col("fenetre.start").alias("debut"), F.col("fenetre.end").alias("fin"), "city", "count")
            .writeStream.queryName("window_watermark").outputMode("update").format("console")
            .option("truncate", "false").option("numRows", 12).option("checkpointLocation", f"{CKPT}/part4_window")
            .trigger(processingTime="10 seconds").start())

late_stats = {"max_epoch": None, "acceptes_en_retard": 0, "ignores": 0, "exemples": []}
fmt_t = lambda e: __import__("datetime").datetime.utcfromtimestamp(e).strftime("%H:%M:%S")

def late_monitor(batch_df, batch_id):
    """Rejoue la règle de Spark : watermark = max(event_time vu aux batchs précédents) - 10 min ; un événement est
    ignoré par l'agrégation si la FENÊTRE (10 min) à laquelle il appartient est déjà fermée, c.-à-d. fin de fenêtre <= watermark."""
    rows = batch_df.select("trip_id", "status", "city", F.col("event_time").cast("long").alias("ep")).collect()
    if not rows: return
    prev = late_stats["max_epoch"]
    wm = prev - 600 if prev else None
    ok_late = dropped = 0
    for r in rows:
        win_start = (r.ep // 600) * 600; win_end = win_start + 600
        lateness = (prev - r.ep) / 60 if prev else 0
        closed = bool(wm and win_end <= wm)
        if closed: dropped += 1
        elif prev and r.ep < prev: ok_late += 1
        if r.trip_id.startswith("T-LATE") or (closed and len(late_stats["exemples"]) < 3):
            verdict = (f"fenêtre [{fmt_t(win_start)}, {fmt_t(win_end)}) déjà fermée (fin {fmt_t(win_end)} <= watermark {fmt_t(wm)}) -> IGNORE"
                       if closed else
                       (f"fenêtre [{fmt_t(win_start)}, {fmt_t(win_end)}) encore ouverte (fin > watermark {fmt_t(wm) if wm else '-'}) -> ACCEPTE, "
                        f"la fenêtre est mise à jour" + (" bien que le retard dépasse 10 min" if lateness > 10 else "")))
            msg = (f"[WATERMARK] batch {batch_id} | {r.trip_id} {r.status} {r.city} event_time={fmt_t(r.ep)} | max event_time vu={fmt_t(prev) if prev else '-'} "
                   f"| retard {lateness:.1f} min | {verdict}")
            print(msg, flush=True); late_stats["exemples"].append(msg)
    late_stats["acceptes_en_retard"] += ok_late; late_stats["ignores"] += dropped
    mx = max(r.ep for r in rows)
    late_stats["max_epoch"] = mx if not prev else max(prev, mx)
    print(f"[WATERMARK] batch {batch_id}: {len(rows)} événements, {ok_late} en retard mais acceptés, {dropped} ignorés "
          f"(watermark={fmt_t(wm) if wm else '-'})", flush=True)

q_late = (events.writeStream.queryName("late_monitor").foreachBatch(late_monitor)
          .option("checkpointLocation", f"{CKPT}/part4_late").trigger(processingTime="10 seconds").start())

# %% [markdown]
# ## Exécution et mesures (débit, latence de micro-batch, watermark)

# %%
metrics = {}
spark.streams.addListener(make_listener(metrics))
queries = [q_console, q_bronze, q_counts, q_window, q_late]
print("Spark UI : http://localhost:4040 (onglet Structured Streaming) | durée :", args.duration, "s")
run_queries(spark, queries, args.duration, metrics)

summary = {name: summarize_progress(p) for name, p in metrics.items()}
summary["watermark_evenements_en_retard"] = {k: v for k, v in late_stats.items() if k != "max_epoch"}
summary["bronze_fichiers_json"] = len([f for f in list_files(spark, BRONZE_RAW) if f.endswith(".json")])
for k, v in summary.items():
    if isinstance(v, dict) and "batches" in v:
        print(f"{k:<20} batches={v['batches']} lignes={v.get('lignes_lues')} débit_entrée={v.get('debit_entree_moy_lignes_s')}/s "
              f"débit_traitement={v.get('debit_traitement_moy_lignes_s')}/s latence_batch_médiane={v.get('latence_microbatch_ms_mediane')} ms")
print("Fichiers JSON dans le Bronze :", summary["bronze_fichiers_json"])
save_results("partie4", summary)
