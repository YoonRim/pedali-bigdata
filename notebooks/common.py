"""Outils partagés par les Parties 2 à 6 (session, chemins du lake, schémas, streaming, mesures).

Exécution normale : cluster Docker (master spark://spark-master:7077, lake sur MinIO s3a://lake).
Mode test local (sans Docker, pour développer) : variables d'environnement
    PEDALI_LOCAL=/tmp/lake            -> lake sur disque local, master local[2]
    PEDALI_STREAM_DIR=/tmp/stream     -> source de streaming = dossier de fichiers JSON (au lieu de Kafka)
    PEDALI_GOLD_FORMAT=parquet        -> Gold en Parquet (au lieu de Delta, si le jar Delta est absent)
    PEDALI_RESULTS_DIR=/tmp/results   -> dossier des results_*.json
"""
import glob, json, os, statistics, sys, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               DoubleType, TimestampType)

# GraphFrames : le jar contient le module Python ; on l'ajoute au PYTHONPATH (équivalent de --packages)
for _j in glob.glob("/opt/spark/jars/graphframes-*.jar"):
    sys.path.insert(0, _j)

LOCAL_LAKE = os.getenv("PEDALI_LOCAL")
LAKE_ROOT = f"file://{LOCAL_LAKE}" if LOCAL_LAKE else "s3a://lake"
STREAM_DIR = os.getenv("PEDALI_STREAM_DIR")
GOLD_FORMAT = os.getenv("PEDALI_GOLD_FORMAT", "delta")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "trips"
RESULTS_DIR = os.getenv("PEDALI_RESULTS_DIR", os.path.dirname(os.path.abspath(__file__)))
SCENARIOS_FILE = os.getenv("PEDALI_SCENARIOS", "/workspace/data/scenarios.json")


def lake(path):
    return f"{LAKE_ROOT}/{path}"


HISTORY = lake("bronze/history/trips_history.jsonl")
STATIONS = lake("reference/stations.json")
SILVER_HISTORY = lake("silver/trips_history")
BRONZE_RAW = lake("bronze/trips_raw")
SILVER_CLEAN = lake("silver/trips_clean")
GOLD_KPI = lake("gold/kpi_city_10min")
GOLD_RATES = lake("gold/rates_city_sliding")
GOLD_SESSIONS = lake("gold/sessions_user")
GRAPH_INPUT = lake("gold/graph_input")
GRAPH_OUT = lake("gold/graph_analysis")
CKPT = lake("checkpoints")

# ---- Schéma explicite des trajets (Partie 3, réutilisé avec from_json en Partie 4) ----
TRIPS_SCHEMA = StructType([
    StructField("trip_id", StringType()), StructField("user_id", StringType()),
    StructField("vehicle_id", StringType()), StructField("vehicle_type", StringType()),
    StructField("start_station", StringType()), StructField("end_station", StringType()),
    StructField("city", StringType()), StructField("status", StringType()),
    StructField("duration_s", IntegerType()), StructField("distance_km", DoubleType()),
    StructField("battery_pct", IntegerType()), StructField("price_mad", DoubleType()),
    StructField("event_time", TimestampType()),
])

# ATTENTION : adapter les noms ci-dessous si le stations.json du professeur utilise d'autres clés.
STATIONS_SCHEMA = StructType([
    StructField("station_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("district", StringType()),
    StructField("zone_type", StringType()), StructField("capacity", IntegerType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
])


def get_spark(app_name, delta=False, shuffle_partitions=8):
    b = (SparkSession.builder.appName(app_name)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions)))
    if LOCAL_LAKE:
        b = b.master("local[2]").config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
    else:
        b = (b.master("spark://spark-master:7077")
             .config("spark.driver.host", "jupyter").config("spark.driver.bindAddress", "0.0.0.0")
             .config("spark.driver.port", "7078").config("spark.blockManager.port", "7079")
             .config("spark.executor.memory", "1g")
             .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
             .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
             .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
             .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    if delta and GOLD_FORMAT == "delta":
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_stations(spark):
    """Lit stations.json avec schéma explicite (tableau JSON ou JSON Lines, détecté automatiquement)."""
    first = spark.read.text(STATIONS).head()[0].strip()
    return (spark.read.schema(STATIONS_SCHEMA).option("multiLine", first.startswith("["))
            .json(STATIONS))


# ---------------------------------------------------------------- expressions partagées
def trip_band_expr(c="duration_s"):
    """court (< 10 min), moyen (10 à 30 min), long (> 30 min) - version native, sans UDF."""
    d = F.col(c)
    return (F.when(d.isNull(), F.lit(None).cast("string")).when(d < 600, "court")
            .when(d <= 1800, "moyen").otherwise("long"))


def period_expr(ts="event_time"):
    """matin 5h-10h, soir 17h-22h, journee le reste (heure locale du Maroc)."""
    h = F.hour(F.from_utc_timestamp(F.col(ts), "Africa/Casablanca"))
    return F.when((h >= 5) & (h < 10), "matin").when((h >= 17) & (h < 22), "soir").otherwise("journee")


# ---------------------------------------------------------------- batch : chronométrage
def bench(fn, n=3):
    """Exécute fn n fois ; renvoie (dernier résultat, médiane des durées en secondes)."""
    times, res = [], None
    for _ in range(n):
        t0 = time.time(); res = fn(); times.append(time.time() - t0)
    return res, round(statistics.median(times), 3)


def stages_of(sc, group):
    """Stages du dernier job lancé sous un job group (bench() relance 3 fois : on ne compte qu'une exécution)."""
    tr = sc.statusTracker()
    jobs = sorted(tr.getJobIdsForGroup(group))
    info = tr.getJobInfo(jobs[-1]) if jobs else None
    return sorted(info.stageIds) if info else []


def save_results(name, data):
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.join(RESULTS_DIR, f"results_{name}.json")
    data = dict(data, _mode="local[2] (exécution de référence)" if LOCAL_LAKE else "cluster")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False, default=str)
    print("Résultats enregistrés :", path)


def load_results(name):
    path = os.path.join(RESULTS_DIR, f"results_{name}.json")
    return json.load(open(path, encoding="utf-8")) if os.path.exists(path) else {}


def delete_path(spark, path):
    """Supprime un dossier du lake (checkpoints, sorties) via l'API Hadoop FileSystem."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(p):
        fs.delete(p, True)


def list_files(spark, path, recursive=True):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p): return []
    it = fs.listFiles(p, recursive)
    out = []
    while it.hasNext(): out.append(it.next().getPath().toString())
    return sorted(out)


# ---------------------------------------------------------------- streaming
def read_raw_stream(spark, starting="earliest", group_id=None, max_offsets=5000):
    """Flux brut : topic Kafka `trips` (colonnes key, value, topic, partition, offset, timestamp).
    En mode test (PEDALI_STREAM_DIR), lit des fichiers JSON et simule ces colonnes."""
    if STREAM_DIR:
        return (spark.readStream.text(STREAM_DIR).withColumnRenamed("value", "value")
                .select(F.lit(None).cast("string").alias("key"), F.col("value"), F.lit(TOPIC).alias("topic"),
                        F.lit(0).alias("partition"), F.abs(F.hash(F.col("value"))).cast("long").alias("offset"),
                        F.current_timestamp().alias("timestamp")))
    r = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("subscribe", TOPIC)
         .option("startingOffsets", starting).option("failOnDataLoss", "false")
         .option("maxOffsetsPerTrigger", max_offsets))
    if group_id: r = r.option("kafka.group.id", group_id)
    return r.load()


def parse_events(raw):
    """value (JSON) -> colonnes typées avec from_json et le schéma de la Partie 3, + métadonnées Kafka."""
    return (raw.select(F.col("value").cast("string").alias("raw_json"),
                       F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                       F.col("timestamp").alias("kafka_timestamp"))
               .withColumn("e", F.from_json("raw_json", TRIPS_SCHEMA))
               .select("raw_json", "kafka_partition", "kafka_offset", "kafka_timestamp", "e.*")
               .filter(F.col("trip_id").isNotNull() & F.col("event_time").isNotNull()))


def upsert_gold(path, keys):
    """Retourne une fonction foreachBatch qui écrit en Delta par MERGE (idempotent : rejouer un micro-batch
    donne le même état). En mode test sans Delta, écrit en Parquet."""
    def _write(batch_df, batch_id):
        if GOLD_FORMAT != "delta":
            batch_df.write.mode("append").parquet(path)
            return
        from delta.tables import DeltaTable
        spark = batch_df.sparkSession
        if DeltaTable.isDeltaTable(spark, path):
            cond = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
            (DeltaTable.forPath(spark, path).alias("t").merge(batch_df.alias("s"), cond)
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        else:
            batch_df.write.format("delta").mode("append").save(path)
    return _write


def make_listener(collect, commit_groups=None):
    """Listener Python : garde tous les progrès de requêtes (débit, latence, offsets, watermark) et, si demandé,
    reporte les offsets traités dans un consumer group Kafka (supervision uniquement : la source de vérité
    reste le checkpoint de Spark)."""
    from pyspark.sql.streaming import StreamingQueryListener
    committers = {}

    def commit(group, end_offsets):
        try:
            from kafka import KafkaConsumer, TopicPartition
            from kafka.structs import OffsetAndMetadata
            if group not in committers:
                committers[group] = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=group,
                                                  enable_auto_commit=False)
            c = committers[group]
            offs = {TopicPartition(t, int(p)): OffsetAndMetadata(int(o), "") for t, parts in end_offsets.items()
                    for p, o in parts.items()}
            c.commit(offs)
        except Exception as ex:                                       # ne jamais casser le pipeline pour la supervision
            print(f"[listener] commit Kafka ignoré ({type(ex).__name__}: {ex})")

    class L(StreamingQueryListener):
        def onQueryStarted(self, event): pass
        def onQueryProgress(self, event):
            p = json.loads(event.progress.json)
            collect.setdefault(p.get("name") or "?", []).append(p)
            grp = (commit_groups or {}).get(p.get("name"))
            if grp and p.get("sources") and p["sources"][0].get("endOffset") and p.get("numInputRows", 0) >= 0:
                commit(grp, p["sources"][0]["endOffset"])
        def onQueryIdle(self, event): pass
        def onQueryTerminated(self, event): pass
    return L()


def summarize_progress(progress):
    """Résumé chiffré d'une liste de progrès : débit, latence de micro-batch, offsets, watermark."""
    if not progress: return {"batches": 0}
    act = [p for p in progress if p.get("numInputRows", 0) > 0]
    exec_ms = sorted(p["durationMs"].get("triggerExecution", 0) for p in act) or [0]
    pick = lambda xs, q: xs[min(len(xs) - 1, int(q * len(xs)))]
    first, last = progress[0], progress[-1]
    wm = [p.get("eventTime", {}).get("watermark") for p in progress if p.get("eventTime")]
    return {"batches": len(progress), "batches_avec_donnees": len(act),
            "lignes_lues": sum(p.get("numInputRows", 0) for p in progress),
            "debit_entree_moy_lignes_s": round(statistics.mean([p.get("inputRowsPerSecond", 0) for p in act]), 1) if act else 0,
            "debit_traitement_moy_lignes_s": round(statistics.mean([p.get("processedRowsPerSecond", 0) for p in act]), 1) if act else 0,
            "latence_microbatch_ms_mediane": pick(exec_ms, .5), "latence_microbatch_ms_p95": pick(exec_ms, .95),
            "premier_batch_id": first.get("batchId"), "dernier_batch_id": last.get("batchId"),
            "startOffset_premier_batch": first["sources"][0].get("startOffset") if first.get("sources") else None,
            "endOffset_dernier_batch": last["sources"][0].get("endOffset") if last.get("sources") else None,
            "watermark_final": wm[-1] if wm else None}


def run_queries(spark, queries, duration, collect, interval=15):
    """Laisse tourner les requêtes `duration` secondes (ou jusqu'à erreur), affiche un point régulier, puis les arrête."""
    t0 = time.time()
    try:
        while time.time() - t0 < duration:
            time.sleep(min(interval, max(1, duration - (time.time() - t0))))
            for q in queries:
                if q.exception() is not None:
                    raise RuntimeError(f"Requête {q.name} en erreur : {q.exception()}")
            line = " | ".join(f"{q.name}: batch {q.lastProgress['batchId']} ({q.lastProgress['numInputRows']} lignes)"
                              for q in queries if q.lastProgress)
            print(f"[{int(time.time() - t0):>4} s] {line}", flush=True)
    finally:
        for q in queries:
            try: q.stop()
            except Exception: pass


def pagerank_reference(vertex_ids, edge_pairs, num_iter=10, reset=0.15):
    """PageRank NumPy de référence qui reproduit exactement GraphX.staticPageRank (et donc GraphFrames.pageRank(maxIter),
    qui l'appelle), vérifié à 1e-15 près sur les 400 stations : rang initial 1.0 ; à chaque itération,
    rang(v) <- reset + (1 - reset) * somme(rang(u) / degre_sortant(u)) sur les arêtes u -> v ; puis, à la fin, les rangs sont
    normalisés pour que leur somme soit égale au nombre de sommets (GraphX corrige ainsi la masse perdue par les sommets
    sans arête sortante). Sert d'oracle indépendant pour contrôler les deux moteurs."""
    import numpy as np
    idx = {v: i for i, v in enumerate(vertex_ids)}
    src = np.array([idx[s] for s, _ in edge_pairs]); dst = np.array([idx[d] for _, d in edge_pairs])
    out_deg = np.bincount(src, minlength=len(idx)).astype(float)
    r = np.ones(len(idx))
    for _ in range(num_iter):
        contrib = np.zeros(len(idx))
        np.add.at(contrib, dst, r[src] / out_deg[src])
        r = reset + (1 - reset) * contrib
    r *= len(idx) / r.sum()
    return {v: float(r[i]) for v, i in idx.items()}
