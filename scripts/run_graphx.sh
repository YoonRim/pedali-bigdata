#!/usr/bin/env bash
# Lance l'analyse GraphX (Scala) dans le conteneur jupyter, sur le cluster Spark, avec spark-shell.
# Prérequis : python3 /workspace/notebooks/partie6_graphframes.py a déjà exporté les Parquet (lake/gold/graph_input).
set -e
docker exec -i jupyter /opt/spark/bin/spark-shell \
  --master spark://spark-master:7077 --name Pedali-Partie6-GraphX --driver-java-options "-Dfile.encoding=UTF-8 -Dsun.stdout.encoding=UTF-8" \
  --conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=7078 --conf spark.blockManager.port=7079 --conf spark.executor.memory=1g \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  -i /workspace/graphx/PedaliGraphX.scala < /dev/null
