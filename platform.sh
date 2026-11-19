#!/usr/bin/env bash
# Start / stop the whole platform in dependency order (VM memory budget, cahier des charges §12.1).
#   ./platform.sh start [core|all]   core = HDFS, YARN, MySQL, Kafka   (default: all)
#   ./platform.sh stop
#   ./platform.sh status             services + web UIs
set -uo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
source "$ROOT/infra/vm/env.sh"
source "$ROOT/infra/vm/lib.sh"

mysql_ctl() { sudo systemctl "$1" mysql 2>/dev/null || sudo service mysql "$1"; }

start_core() {
  echo "== HDFS + YARN"
  start-dfs.sh && start-yarn.sh
  hdfs dfsadmin -safemode wait
  echo "== MySQL";  mysql_ctl start
  echo "== Kafka";  bash "$ROOT/infra/vm/kafka_ctl.sh" start; wait_port 9092 kafka 90
}

start_all() {
  start_core
  echo "== Hive";     bash "$ROOT/hive/hive_ctl.sh" start
  echo "== Flume";    bash "$ROOT/flume/flume_ctl.sh" start
  echo "== Airflow";  bash "$ROOT/airflow/airflow_ctl.sh" start
  echo "== Superset"; bash "$ROOT/superset/superset_ctl.sh" start
}

stop_all() {
  bash "$ROOT/infra/vm/run_streaming.sh" stop
  bash "$ROOT/superset/superset_ctl.sh" stop
  bash "$ROOT/airflow/airflow_ctl.sh" stop
  bash "$ROOT/flume/flume_ctl.sh" stop
  bash "$ROOT/hive/hive_ctl.sh" stop
  bash "$ROOT/infra/vm/kafka_ctl.sh" stop
  stop-yarn.sh; stop-dfs.sh
  mysql_ctl stop
}

status() {
  echo "== Java processes (jps)"; jps | grep -v Jps | sort -k2
  echo "== services"
  bash "$ROOT/infra/vm/kafka_ctl.sh" status
  bash "$ROOT/hive/hive_ctl.sh" status
  bash "$ROOT/flume/flume_ctl.sh" status | head -1
  bash "$ROOT/infra/vm/run_streaming.sh" status
  service_status airflow; service_status superset
  echo "== web UIs"
  for ui in "HDFS NameNode|9870" "YARN ResourceManager|8088" "HiveServer2|10002" \
            "Spark streaming (raw)|4040" "Spark streaming (KPI)|4041" "Airflow|8080" "Superset|8089"; do
    name=${ui%%|*}; port=${ui#*|}
    if (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null; then s=UP; else s=--; fi
    printf "  %-24s http://localhost:%-6s %s\n" "$name" "$port" "$s"
  done
  free -h | head -2
}

case "${1:-status}" in
  start)  if [ "${2:-all}" = core ]; then start_core; else start_all; fi; status ;;
  stop)   stop_all ;;
  status) status ;;
  *) echo "usage: $0 start [core|all] | stop | status"; exit 2 ;;
esac
