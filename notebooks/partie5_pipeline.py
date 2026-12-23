# %% [markdown]
# # Pedali.ma - Partie 5 : pipeline de production Spark-Kafka (Bronze -> Silver -> Gold)
# Rim BRIDILA & Abdellah ELOUALI.
#   phase run    : lance le pipeline streaming pendant --duration secondes puis l'arrête proprement
#   phase verify : relit en batch Silver et Gold, affiche DESCRIBE HISTORY, les offsets du checkpoint et vérifie
#                  l'absence de perte et de doublon par rapport au topic Kafka
# Procédure de reprise après arrêt (item 6) : voir README.md, section « Partie 5 ».

# %%
import argparse, json, os
from pyspark.sql import functions as F
from common import (get_spark, read_raw_stream, parse_events, read_stations, trip_band_expr, upsert_gold, make_listener,
                    summarize_progress, run_queries, save_results, delete_path, list_files, SILVER_CLEAN, GOLD_KPI, GOLD_RATES,
                    GOLD_SESSIONS, CKPT, KAFKA_BOOTSTRAP, TOPIC, GOLD_FORMAT, STREAM_DIR)

ap = argparse.ArgumentParser()
ap.add_argument("--phase", choices=["run", "verify"], default="run")
ap.add_argument("--duration", type=int, default=180)
ap.add_argument("--label", default="run1", help="nom de l'exécution (run1, run2, avant, apres...) pour les résultats")
ap.add_argument("--queries", default="silver,kpi,rates,sessions", help="sous-ensemble des requêtes à lancer")
ap.add_argument("--reset", action="store_true", help="supprime checkpoints et sorties Silver/Gold (repart de zéro)")
args = ap.parse_known_args()[0]

spark = get_spark("Pedali-Partie5", delta=True)
CK = lambda n: f"{CKPT}/part5_{n}"


def last_committed_offsets(name="silver"):
    """Lit dans le checkpoint les offsets du dernier micro-batch COMMITTÉ (dossiers commits/ et offsets/)."""
    commits = [f for f in list_files(spark, f"{CK(name)}/commits") if os.path.basename(f).isdigit()]
    if not commits: return None, None
    batch = max(int(os.path.basename(f)) for f in commits)
    lines = [r[0] for r in spark.read.text(f"{CK(name)}/offsets/{batch}").collect()]
    return batch, json.loads(lines[-1])               # ligne 1 : version, ligne 2 : métadonnées, ligne 3 : offsets


# ===================================================================================== PHASE RUN
if args.phase == "run":
    if args.reset:
        for p in (SILVER_CLEAN, GOLD_KPI, GOLD_RATES, GOLD_SESSIONS, f"{CKPT}/part5_silver", f"{CKPT}/part5_kpi",
                  f"{CKPT}/part5_rates", f"{CKPT}/part5_sessions", f"{CKPT}/part5_sessions_console"):
            delete_path(spark, p)
    wanted = set(args.queries.split(","))
    prev_batch, prev_offsets = last_committed_offsets("silver")
    print(f"Checkpoint Silver avant démarrage : batch={prev_batch} offsets={prev_offsets}")

    stations = read_stations(spark).select(F.col("station_id").alias("start_station"), "district", "zone_type")

    def clean_stream(group_id=None):
        """Nettoyage + dédoublonnage. Le watermark de 10 min borne l'état de déduplication :
        dropDuplicatesWithinWatermark(["trip_id","status"]) (Spark 3.5) équivaut à dropDuplicates(["trip_id","status"])
        mais purge l'état grâce au watermark, sans avoir à inclure event_time dans la clé."""
        return (parse_events(read_raw_stream(spark, "earliest", group_id))
                .withWatermark("event_time", "10 minutes")
                .dropDuplicatesWithinWatermark(["trip_id", "status"]))

    queries = []
    # ---------- Silver : enrichi (stream-static join), Parquet partitionné par city et date
    if "silver" in wanted:
        silver = (clean_stream("pedali-silver")
                  .join(F.broadcast(stations), "start_station", "left")          # jointure stream-static
                  .withColumn("trip_band", trip_band_expr("duration_s"))
                  .withColumn("event_date", F.to_date("event_time")).drop("raw_json"))
        queries.append(silver.writeStream.queryName("silver").format("parquet").outputMode("append")
                       .partitionBy("city", "event_date").option("path", SILVER_CLEAN)
                       .option("checkpointLocation", CK("silver")).trigger(processingTime="10 seconds").start())

    # ---------- Gold : KPI par ville, fenêtre tumbling de 10 min (trajets terminés), Delta Lake
    if "kpi" in wanted:
        w = F.window("event_time", "10 minutes").alias("w")
        kpi = (clean_stream().filter(F.col("status") == "ENDED").groupBy(w, "city")
               .agg(F.count("*").alias("nb_trajets_termines"), F.round(F.sum("price_mad"), 2).alias("ca_mad"),
                    F.round(F.avg("duration_s"), 1).alias("duree_moyenne_s"))
               .select("city", F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                       "nb_trajets_termines", "ca_mad", "duree_moyenne_s"))
        queries.append(kpi.writeStream.queryName("kpi").outputMode("update")
                       .foreachBatch(upsert_gold(GOLD_KPI, ["city", "window_start"]))
                       .option("checkpointLocation", CK("kpi")).trigger(processingTime="10 seconds").start())

    # ---------- Fenêtre sliding 10 min / pas 5 min : taux de pannes et d'annulation par ville
    if "rates" in wanted:
        w = F.window("event_time", "10 minutes", "5 minutes").alias("w")
        rates = (clean_stream().groupBy(w, "city")
                 .agg(F.count("*").alias("nb_evenements"),
                      F.sum(F.when(F.col("status") == "FAULT_REPORTED", 1).otherwise(0)).alias("nb_pannes"),
                      F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_annulations"),
                      F.sum(F.when(F.col("status") == "RESERVED", 1).otherwise(0)).alias("nb_reservations"))
                 .select("city", F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                         "nb_evenements", "nb_pannes", "nb_annulations", "nb_reservations",
                         F.round(F.col("nb_pannes") / F.col("nb_evenements"), 4).alias("taux_pannes"),
                         F.round(F.col("nb_annulations") / F.col("nb_evenements"), 4).alias("taux_annulation")))
        queries.append(rates.writeStream.queryName("rates").outputMode("update")
                       .foreachBatch(upsert_gold(GOLD_RATES, ["city", "window_start"]))
                       .option("checkpointLocation", CK("rates")).trigger(processingTime="10 seconds").start())

    # ---------- Fenêtre de session : inactivité de 5 min par user_id
    # Spark n'autorise pas le mode update avec session_window : (1) Parquet en append = sessions CLOSES (watermark 10 min
    # + inactivité 5 min => ~15 min de délai), exactly-once ; (2) console en complete = vue immédiate des sessions en cours,
    # sur un flux dédoublonné sans watermark (état non borné : usage démo uniquement).
    def session_agg(df):
        return (df.groupBy(F.session_window("event_time", "5 minutes").alias("s"), "user_id")
                .agg(F.min("event_time").alias("debut"), F.max("event_time").alias("fin"),
                     F.sum(F.when(F.col("status") == "RESERVED", 1).otherwise(0)).alias("nb_trajets_enchaines"),
                     F.count("*").alias("nb_evenements"))
                .select("user_id", "debut", "fin", (F.col("fin").cast("long") - F.col("debut").cast("long")).alias("duree_session_s"),
                        "nb_trajets_enchaines", "nb_evenements"))
    if "sessions" in wanted:
        queries.append(session_agg(clean_stream()).writeStream.queryName("sessions").outputMode("append").format("parquet")
                       .option("path", GOLD_SESSIONS).option("checkpointLocation", CK("sessions"))
                       .trigger(processingTime="10 seconds").start())
        live = session_agg(parse_events(read_raw_stream(spark, "earliest")).dropDuplicates(["trip_id", "status"])) \
            .orderBy(F.desc("nb_trajets_enchaines"), F.desc("duree_session_s")).limit(8)
        queries.append(live.writeStream.queryName("sessions_live").outputMode("complete").format("console")
                       .option("truncate", "false").option("checkpointLocation", CK("sessions_console"))
                       .trigger(processingTime="10 seconds").start())

    metrics = {}
    spark.streams.addListener(make_listener(metrics, commit_groups={"silver": "pedali-silver"}))
    print(f"[{args.label}] {len(queries)} requêtes démarrées pour {args.duration} s | Spark UI : http://localhost:4040")
    run_queries(spark, queries, args.duration, metrics)

    summary = {n: summarize_progress(p) for n, p in metrics.items()}
    next_batch, next_offsets = last_committed_offsets("silver")
    resume = {"checkpoint_avant": prev_offsets, "checkpoint_apres": next_offsets,
              "startOffset_premier_batch": summary.get("silver", {}).get("startOffset_premier_batch")}
    if prev_offsets and resume["startOffset_premier_batch"]:
        resume["reprise_exacte"] = resume["startOffset_premier_batch"] == prev_offsets
        print(f"REPRISE : startOffset du 1er micro-batch = {resume['startOffset_premier_batch']} ; "
              f"endOffset du dernier batch de l'exécution précédente = {prev_offsets} -> "
              f"{'IDENTIQUES, reprise au bon offset' if resume['reprise_exacte'] else 'DIFFERENTS'}")
    summary["reprise"] = resume
    for k, v in summary.items():
        if isinstance(v, dict) and "batches" in v:
            print(f"{k:<16} batches={v['batches']} lignes={v.get('lignes_lues')} débit_entrée={v.get('debit_entree_moy_lignes_s')}/s "
                  f"débit_traitement={v.get('debit_traitement_moy_lignes_s')}/s latence_batch_médiane={v.get('latence_microbatch_ms_mediane')} ms "
                  f"p95={v.get('latence_microbatch_ms_p95')} ms")
    save_results(f"partie5_{args.label}", summary)

# ===================================================================================== PHASE VERIFY
else:
    out = {"label": args.label}
    silver = spark.read.parquet(SILVER_CLEAN)
    out["silver_lignes"] = silver.count()
    dups = silver.groupBy("trip_id", "status").count().filter("count > 1")
    out["silver_doublons_trip_id_status"] = dups.count()
    print(f"[{args.label}] Silver : {out['silver_lignes']} lignes | groupes (trip_id,status) en double : {out['silver_doublons_trip_id_status']}")
    silver.groupBy("city").count().orderBy("city").show()
    print("Fichiers Silver :", len([f for f in list_files(spark, SILVER_CLEAN) if f.endswith('.parquet')]), "fichiers Parquet (partitions city=/event_date=)")

    # ---- Gold Delta : relecture batch + DESCRIBE HISTORY
    if GOLD_FORMAT == "delta":
        gold = spark.read.format("delta").load(GOLD_KPI)
        print("Gold Delta (kpi_city_10min), 10 dernières fenêtres :"); gold.orderBy(F.desc("window_start"), "city").show(10, truncate=False)
        out["gold_lignes"] = gold.count()
        hist = spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_KPI}`")
        hist.select("version", "timestamp", "operation", "operationMetrics").show(10, truncate=False)
        out["gold_versions"] = hist.count()
        print("Versions Delta :", out["gold_versions"])

    # ---- offsets du checkpoint (dernier batch commité)
    batch, offsets = last_committed_offsets("silver")
    out["checkpoint_dernier_batch_commite"], out["checkpoint_offsets"] = batch, offsets
    print(f"Checkpoint Silver : dernier batch commité = {batch}, offsets = {offsets}")
    for f in [x for x in list_files(spark, f"{CK('silver')}/offsets") if os.path.basename(x).isdigit()][-3:]:
        print("  ", f, "->", [r[0] for r in spark.read.text(f).collect()][-1])

    # ---- Perte / doublon : relecture batch du topic Kafka jusqu'aux offsets du checkpoint
    if offsets and not STREAM_DIR:
        k = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("subscribe", TOPIC)
             .option("startingOffsets", "earliest").option("endingOffsets", json.dumps(offsets)).load())
        ev = parse_events(k)
        out["kafka_messages_lus"] = ev.count()
        kd = ev.dropDuplicates(["trip_id", "status"])
        out["kafka_evenements_distincts"] = kd.count()
        missing = kd.join(silver.select("trip_id", "status").dropDuplicates(), ["trip_id", "status"], "left_anti") \
                    .withColumn("retard_s", F.col("kafka_timestamp").cast("long") - F.col("event_time").cast("long"))
        out["absents_du_silver"] = missing.count()
        out["absents_car_trop_en_retard"] = missing.filter("retard_s >= 540").count()      # >= 9 min : au-delà du watermark
        out["absents_inexpliques"] = missing.filter("retard_s < 540").count()
        print(f"Kafka (jusqu'aux offsets du checkpoint) : {out['kafka_messages_lus']} messages, {out['kafka_evenements_distincts']} distincts "
              f"-> Silver : {out['silver_lignes']} | absents : {out['absents_du_silver']} dont {out['absents_car_trop_en_retard']} "
              f"événements trop en retard (> watermark) et {out['absents_inexpliques']} inexpliqués")
        out["sans_perte"] = out["absents_inexpliques"] == 0
        out["sans_doublon"] = out["silver_doublons_trip_id_status"] == 0
        print("=> SANS PERTE :", out["sans_perte"], "| SANS DOUBLON :", out["sans_doublon"])
    save_results(f"partie5_verify_{args.label}", out)
