#!/usr/bin/env bash
# Envoie l'historique et le référentiel stations dans MinIO (lake/bronze/history et lake/reference)
# Usage : ./scripts/upload_data.sh [dossier_données]   (par défaut ./data)
set -e
DATA="${1:-$(pwd)/data}"
docker run --rm --network pedali_default -v "$DATA:/data:ro" --entrypoint /bin/sh minio/mc:latest -c "
  mc alias set local http://minio:9000 minioadmin minioadmin123 >/dev/null &&
  mc cp /data/trips_history.jsonl local/lake/bronze/history/trips_history.jsonl &&
  mc cp /data/stations.json local/lake/reference/stations.json &&
  mc ls --recursive local/lake/bronze/history local/lake/reference"
