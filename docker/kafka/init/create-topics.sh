#!/usr/bin/env bash
# Creation du topic Kafka `orders` avec 3 partitions (cf. cahier des charges).
# Ce script est monte dans le conteneur kafka-init et s'execute une fois au demarrage.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:9092}"
TOPIC="${KAFKA_TOPIC_ORDERS:-orders}"
PARTITIONS="${KAFKA_PARTITIONS:-3}"

echo "Attente de la disponibilite du broker Kafka (${BOOTSTRAP})..."
until /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; do
  sleep 3
done

echo "Creation du topic '${TOPIC}' (${PARTITIONS} partitions, facteur de replication 1)..."
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" \
  --create --if-not-exists \
  --topic "${TOPIC}" \
  --partitions "${PARTITIONS}" \
  --replication-factor 1

echo "--- Description du topic ---"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --describe --topic "${TOPIC}"
echo "Init Kafka termine."
