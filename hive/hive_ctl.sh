#!/usr/bin/env bash
# hive_ctl.sh start|stop|status|ddl|repair|beeline [sql]
#   start   : metastore (:9083) then HiveServer2 (:10000)
#   ddl     : create the database `energy` and every external table (hive/*.sql)
#   repair  : MSCK REPAIR TABLE on every partitioned table (after new data)
#   beeline : open a Beeline session (or run the given SQL)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/infra/vm/env.sh"
source "$ROOT/infra/vm/lib.sh"
export JAVA_HOME=$JAVA8_HOME
URL="jdbc:hive2://localhost:10000/default"

beeline_run() { "$HIVE_HOME/bin/beeline" -u "$URL" -n "$USER" --silent=true --showWarnings=false "$@"; }

case "${1:-status}" in
  start)
    start_service hive-metastore "$HIVE_HOME/bin/hive" --service metastore
    wait_port 9083 hive-metastore 180
    start_service hiveserver2 "$HIVE_HOME/bin/hive" --service hiveserver2
    wait_port 10000 hiveserver2 300 ;;
  stop)
    stop_service hiveserver2; stop_service hive-metastore ;;
  status)
    service_status hive-metastore; service_status hiveserver2 ;;
  ddl)
    for f in "$ROOT"/hive/0*.sql; do echo "== $f"; beeline_run -f "$f"; done ;;
  repair)
    beeline_run -f "$ROOT/hive/repair_partitions.sql" ;;
  beeline)
    shift
    if [ $# -gt 0 ]; then beeline_run -e "$*"; else "$HIVE_HOME/bin/beeline" -u "$URL/energy" -n "$USER"; fi ;;
  *) echo "usage: $0 start|stop|status|ddl|repair|beeline [sql]"; exit 2 ;;
esac
