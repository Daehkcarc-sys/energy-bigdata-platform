#!/usr/bin/env bash
# airflow_ctl.sh init|start|stop|status|run
#   start : airflow standalone (api-server :8080, scheduler, dag-processor, triggerer)
#   run   : unpause and trigger the DAG energy_daily_pipeline, then follow its state
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/infra/vm/env.sh"
source "$ROOT/infra/vm/lib.sh"

export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER=$AIRFLOW_HOME/dags
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
# demo VM: every visitor of the UI is admin, no login page
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True
export AIRFLOW__API__PORT=8080
export AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=30
export ENERGY_PROJECT_ROOT=$ROOT
AIRFLOW="$AIRFLOW_VENV/bin/airflow"
DAG=energy_daily_pipeline

case "${1:-status}" in
  init)   "$AIRFLOW" db migrate ;;
  start)  start_service airflow "$AIRFLOW" standalone
          wait_port 8080 airflow-api-server 240 ;;
  stop)   stop_service airflow; pkill -f "airflow (scheduler|dag-processor|triggerer|api-server)" 2>/dev/null || true ;;
  status) service_status airflow; "$AIRFLOW" dags list 2>/dev/null | grep -E "dag_id|$DAG" || true ;;
  run)
    "$AIRFLOW" dags unpause "$DAG"
    "$AIRFLOW" dags trigger "$DAG"
    echo "follow it at http://localhost:8080/dags/$DAG (Graph view)"
    for _ in $(seq 1 120); do
      state=$("$AIRFLOW" dags list-runs "$DAG" -o plain 2>/dev/null | awk 'NR==2 {print $3}')
      echo "$(date +%T) run state: ${state:-?}"
      case "$state" in success|failed) break ;; esac
      sleep 15
    done ;;
  *) echo "usage: $0 init|start|stop|status|run"; exit 2 ;;
esac
