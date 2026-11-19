#!/usr/bin/env bash
# flume_ctl.sh start|stop|status|generator [args]
#   start      : Flume agent agent1 (flume/energy_logs.conf) in background
#   generator  : gateway log generator in the foreground (args passed to generate_gateway_logs.py)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/infra/vm/env.sh"
source "$ROOT/infra/vm/lib.sh"
export JAVA_HOME=$JAVA8_HOME

case "${1:-status}" in
  start)
    start_service flume-agent "$FLUME_HOME/bin/flume-ng" agent -n agent1 \
      -c "$FLUME_HOME/conf" -f "$ROOT/flume/energy_logs.conf" -Dflume.root.logger=INFO,console ;;
  stop)   stop_service flume-agent ;;
  status) service_status flume-agent
          hdfs dfs -ls -R /datalake/raw/meter_logs 2>/dev/null | tail -5 ;;
  generator)
    shift
    "$PROJECT_VENV/bin/python" "$ROOT/flume/generate_gateway_logs.py" \
      --output /var/log/energy-gateway/gateway-generator.log "$@" ;;
  *) echo "usage: $0 start|stop|status|generator [args]"; exit 2 ;;
esac
