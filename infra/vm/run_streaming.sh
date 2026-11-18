#!/usr/bin/env bash
# Start / stop Amine's streaming chain on the VM (Spark in local[2], outside YARN — §12.1).
#   infra/vm/run_streaming.sh start      # raw archiver (Flux 1) + realtime KPIs (Flux 4)
#   infra/vm/run_streaming.sh producer   # replay the readings (foreground, Ctrl-C to stop)
#   infra/vm/run_streaming.sh stop
#   infra/vm/run_streaming.sh status
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
source "$HERE/env.sh"
export JAVA_HOME=$JAVA17_HOME
LOGS="$BIGDATA_DATA/logs"; mkdir -p "$LOGS"

submit() {  # name script args...
  local name=$1 script=$2; shift 2
  nohup "$SPARK_HOME/bin/spark-submit" --master "local[2]" --driver-memory 1g \
    --name "$name" --packages "$SPARK_KAFKA_PKG" \
    --py-files "$ROOT/spark/energy_schemas.py" "$ROOT/spark/$script" "$@" \
    > "$LOGS/$name.log" 2>&1 &
  echo $! > "$LOGS/$name.pid"
  echo "$name started (pid $(cat "$LOGS/$name.pid"), log $LOGS/$name.log)"
}

TARIFFS=/datalake/reference/tariffs.csv
hdfs dfs -test -d /datalake/raw/tariffs 2>/dev/null && TARIFFS=/datalake/raw/tariffs

case "${1:-status}" in
  start)
    submit energy-raw-archiver raw_archiver.py
    submit energy-realtime-kpis realtime_kpis.py --tariffs-path "hdfs://localhost:9000$TARIFFS" --console ;;
  producer)
    shift
    "$PROJECT_VENV/bin/python" "$ROOT/producer/meter_producer.py" --input "$ROOT/data/meter_readings_subset.csv" "$@" ;;
  stop)
    for n in energy-raw-archiver energy-realtime-kpis; do
      [ -f "$LOGS/$n.pid" ] && kill "$(cat "$LOGS/$n.pid")" 2>/dev/null && echo "$n stopped" || true
      rm -f "$LOGS/$n.pid"
    done ;;
  status)
    for n in energy-raw-archiver energy-realtime-kpis; do
      if [ -f "$LOGS/$n.pid" ] && kill -0 "$(cat "$LOGS/$n.pid")" 2>/dev/null; then echo "$n RUNNING"; else echo "$n STOPPED"; fi
    done ;;
  *) echo "usage: $0 start|producer|stop|status"; exit 2 ;;
esac
