#!/usr/bin/env bash
# Create the project topics (idempotent). Usage: kafka/create_topics.sh [bootstrap]
# Dev (Docker): docker exec energy-kafka bash /project-kafka/create_topics.sh  (or see README)
set -euo pipefail
BOOTSTRAP="${1:-localhost:9092}"
KAFKA_BIN="${KAFKA_HOME:-/opt/kafka}/bin"

create() {  # name partitions retention_ms
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 \
    --config retention.ms="$3" --config compression.type=producer
}

create meter_readings 3 604800000   # 7 days: Spark jobs can replay after a crash
create energy_alerts  1 2592000000  # 30 days

"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic meter_readings
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic energy_alerts
