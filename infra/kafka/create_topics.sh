#!/usr/bin/env bash
# ==============================================================================
# SocialPulse (SOC-10) — Création idempotente des 5 topics Kafka (mode KRaft)
# Usage :
#   ./infra/kafka/create_topics.sh                   # via conteneur socialpulse-kafka
#   BOOTSTRAP=kafka-broker:29092 ./infra/kafka/create_topics.sh
# ==============================================================================
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-localhost:29092}"
PARTITIONS="${PARTITIONS:-3}"
REPLICATION="${REPLICATION:-1}"
CONTAINER="${KAFKA_CONTAINER:-socialpulse-kafka}"
TOPICS=(
  "social.users"
  "social.posts"
  "social.comments"
  "social.reactions"
  "social.shares"
)

for topic in "${TOPICS[@]}"; do
  docker exec "${CONTAINER}" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION}"
done

echo ""
echo "=== Topics Kafka SocialPulse vérifiés ==="
docker exec "${CONTAINER}" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "${BOOTSTRAP}" \
  --describe \
  --topic "social\..*"
