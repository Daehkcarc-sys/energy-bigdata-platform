#!/usr/bin/env bash
# superset_ctl.sh init|start|stop|status|dashboards
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/infra/vm/env.sh"
source "$ROOT/infra/vm/lib.sh"
export FLASK_APP=superset
SUPERSET="$SUPERSET_VENV/bin/superset"

case "${1:-status}" in
  init)
    "$SUPERSET" db upgrade
    "$SUPERSET" fab create-admin --username admin --firstname Energy --lastname Admin \
      --email admin@energy.local --password admin 2>/dev/null || true
    "$SUPERSET" init ;;
  start)
    start_service superset "$SUPERSET_VENV/bin/gunicorn" -w 2 --threads 4 -k gthread --timeout 300 \
      -b 0.0.0.0:8089 "superset.app:create_app()"
    wait_port 8089 superset 180 ;;
  stop)   stop_service superset ;;
  status) service_status superset ;;
  dashboards) "$SUPERSET_VENV/bin/python" "$ROOT/superset/bootstrap_dashboards.py" ;;
  *) echo "usage: $0 init|start|stop|status|dashboards"; exit 2 ;;
esac
