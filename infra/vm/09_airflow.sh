#!/usr/bin/env bash
# Reference VM — step 9: Apache Airflow 3 (standalone), DAG folder = <project>/airflow/dags.
# Airflow 3.3.2 is the newest release that still supports Python 3.10 (Ubuntu 22.04).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
source "$HERE/env.sh"

PYV=$(python3 -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")')
python3 -m venv "$AIRFLOW_VENV"
"$AIRFLOW_VENV/bin/pip" install --upgrade pip
"$AIRFLOW_VENV/bin/pip" install "apache-airflow==$AIRFLOW_VERSION" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-$AIRFLOW_VERSION/constraints-$PYV.txt"

mkdir -p "$AIRFLOW_HOME"
ln -sfn "$ROOT/airflow/dags" "$AIRFLOW_HOME/dags"
bash "$ROOT/airflow/airflow_ctl.sh" init
echo "OK — start with airflow/airflow_ctl.sh start (UI http://localhost:8080). Next: 10_superset.sh"
