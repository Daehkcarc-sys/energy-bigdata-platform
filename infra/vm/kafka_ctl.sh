#!/usr/bin/env bash
# kafka_ctl.sh start|stop|status — always with Java 17 and a 1 GB heap (§12.1)
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/env.sh"
export JAVA_HOME=$JAVA17_HOME
export KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"

case "${1:-status}" in
  start)  "$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$KAFKA_HOME/config/server.properties"
          echo "Kafka starting (logs: $KAFKA_HOME/logs/server.log)" ;;
  stop)   "$KAFKA_HOME/bin/kafka-server-stop.sh" || true ;;
  status) if "$KAFKA_HOME/bin/kafka-broker-api-versions.sh" --bootstrap-server localhost:9092 >/dev/null 2>&1;
          then echo "Kafka UP"; else echo "Kafka DOWN"; exit 1; fi ;;
  *) echo "usage: $0 start|stop|status"; exit 2 ;;
esac
