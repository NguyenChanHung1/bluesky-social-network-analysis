#!/usr/bin/env bash
# Start Kafka, Elasticsearch and Kibana, and create the Kafka topic. Safe to run again.
set -euo pipefail
cd "$(dirname "$0")/.."

[ -f .env ] || cp .env.example .env
set -a; source .env; set +a

# Create the data folders first, otherwise Docker creates them owned by root.
for dir in "${KAFKA_DATA:-}" "${ES_DATA:-}"; do
  if [ -n "$dir" ]; then mkdir -p "$dir"; fi
done

docker compose --env-file .env -f infra/docker-compose.yml up -d --wait

# Kafka only deletes closed segments: segment.ms closes them hourly, retention.ms keeps 6 hours.
docker exec bluesky-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic bluesky.raw --partitions 6 \
  --config compression.type=zstd \
  --config retention.ms=21600000 \
  --config segment.ms=3600000

echo "Ready: Kafka localhost:9092, Elasticsearch http://localhost:9200, Kibana http://localhost:5601"
