set -euo pipefail
BROKER="kafka:9092"
TOPICS=(payments sales)
for t in "${TOPICS[@]}"; do
docker exec kafka /opt/bitnami/kafka/bin/kafka-topics.sh \
--create --if-not-exists --topic "$t" --bootstrap-server "$BROKER" \
--replication-factor 1 --partitions 1 || true
echo "Ensured topic: $t"
done