"""Partie 1 - SparkSession connectée au cluster standalone + vérifications.
Lancer dans le conteneur Jupyter :  docker exec -it jupyter python3 /workspace/notebooks/partie1_cluster.py
(ou exécuter les cellules du notebook partie1_cluster.ipynb)
"""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Pedali-Partie1")
    .master("spark://spark-master:7077")
    # le driver tourne dans le conteneur "jupyter" : les executors doivent pouvoir le joindre
    .config("spark.driver.host", "jupyter")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.driver.port", "7078")
    .config("spark.blockManager.port", "7079")
    .config("spark.executor.memory", "1g")
    # accès MinIO via S3A
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
sc = spark.sparkContext

# --- 1) Informations demandées par l'énoncé -------------------------------
print("Version de Spark  :", spark.version)
print("Master            :", sc.master)
print("appName           :", sc.appName)
print("defaultParallelism:", sc.defaultParallelism, "(= nombre de coeurs disponibles)")

# --- 2) Preuve que le calcul est bien distribué sur les 2 Workers ----------
import socket
hosts = (sc.parallelize(range(400), 8)
           .map(lambda _: socket.gethostname())
           .distinct().collect())
print("Executors ayant travaillé :", sorted(hosts))

# --- 3) Test de bout en bout Spark -> MinIO (S3A) ---------------------------
test_path = "s3a://lake/tmp/smoke_test"
spark.range(1000).write.mode("overwrite").parquet(test_path)
print("Relecture MinIO, nombre de lignes :", spark.read.parquet(test_path).count())

print("Driver UI : http://localhost:4040   |   Master UI : http://localhost:8080")
# spark.stop()   # laisser la session ouverte pour prendre la capture de la Spark UI
