#!/usr/bin/env bash
# Lance le producteur Kafka DANS le conteneur jupyter (20 événements/s par défaut), en arrière-plan.
# Usage : ./scripts/start_producer.sh [rate]      Arrêt : docker exec jupyter pkill -f producer.py
RATE="${1:-20}"
docker exec -d jupyter sh -c "python3 /workspace/producer/producer.py --mode kafka --rate $RATE --stations /workspace/data/stations.json > /workspace/data/producer.log 2>&1"
sleep 3; echo "Producteur lancé ($RATE ev/s). Suivi : docker exec jupyter tail -f /workspace/data/producer.log"
