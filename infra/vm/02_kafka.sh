#!/usr/bin/env bash
# Reference VM — step 2: Kafka 4.2.2 single node in KRaft mode (no ZooKeeper), Java 17.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/env.sh"
source "$HERE/lib.sh"
export JAVA_HOME=$JAVA17_HOME

install_archive "kafka_2.13-$KAFKA_VERSION.tgz" "kafka_2.13-$KAFKA_VERSION" "$KAFKA_HOME"

CONF="$KAFKA_HOME/config/server.properties"
mkdir -p "$BIGDATA_DATA/kafka-logs"
# keep data out of /tmp (wiped at reboot) and forbid accidental topic creation
sed -i "s|^log.dirs=.*|log.dirs=$BIGDATA_DATA/kafka-logs|" "$CONF"
grep -q "^auto.create.topics.enable" "$CONF" || echo "auto.create.topics.enable=false" >> "$CONF"

if [ ! -f "$BIGDATA_DATA/kafka-logs/meta.properties" ]; then
  CLUSTER_ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
  "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone -t "$CLUSTER_ID" -c "$CONF"
fi

bash "$HERE/kafka_ctl.sh" start
wait_port 9092 kafka 90
bash "$HERE/../../kafka/create_topics.sh" localhost:9092
echo "OK — next: 03_spark.sh"
