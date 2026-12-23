#!/usr/bin/env bash
# Démonstration de la reprise après arrêt (Partie 5, item 6). Prérequis : stack démarrée, producteur lancé
# (./scripts/start_producer.sh). Durée totale : environ 12 minutes.
set -e
PY="docker exec jupyter python3 /workspace/notebooks/partie5_pipeline.py"
echo "=== 1. Run 1 (3 min) : le pipeline démarre de zéro ==="
$PY --phase run --duration 180 --label run1 --reset
echo "=== 2. Comptage après arrêt (AVANT) ==="
$PY --phase verify --label avant
echo "=== 3. Consumer group Kafka (supervision) ==="
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group pedali-silver || true
echo "=== 4. Le producteur continue pendant 2 minutes, pipeline ARRÊTÉ ==="
sleep 120
echo "=== 5. Run 2 : redémarrage sur le même checkpoint ==="
$PY --phase run --duration 120 --label run2
echo "=== 6. Comptage après redémarrage (APRÈS) ==="
$PY --phase verify --label apres
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group pedali-silver || true
docker run --rm --network pedali_default --entrypoint /bin/sh minio/mc:latest -c \
  "mc alias set local http://minio:9000 minioadmin minioadmin123 >/dev/null && mc ls --recursive local/lake/ | head -60"
