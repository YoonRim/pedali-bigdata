#!/usr/bin/env bash
# Démarre toute la plateforme et affiche les preuves demandées (Partie 1)
set -e
docker compose up -d --build
echo "Attente des services (30 s)..."; sleep 30
echo; echo "=== Conteneurs ==="; docker compose ps
echo; echo "=== Topic Kafka 'trips' ==="
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic trips
echo; echo "=== Bucket MinIO 'lake' ==="
docker run --rm --network pedali_default --entrypoint /bin/sh minio/mc:latest -c \
  "mc alias set local http://minio:9000 minioadmin minioadmin123 >/dev/null && mc ls --recursive local/lake/"
echo; echo "Spark Master UI : http://localhost:8080  (2 Workers ALIVE attendus)"
echo "MinIO Console   : http://localhost:9001  (minioadmin / minioadmin123)"
echo "JupyterLab      : http://localhost:8888"
