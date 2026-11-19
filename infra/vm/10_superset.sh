#!/usr/bin/env bash
# Reference VM — step 10: Apache Superset 6 connected to HiveServer2 (PyHive), dashboards created by API.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
source "$HERE/env.sh"

python3 -m venv "$SUPERSET_VENV"
"$SUPERSET_VENV/bin/pip" install --upgrade pip wheel
"$SUPERSET_VENV/bin/pip" install "apache-superset[hive]==$SUPERSET_VERSION" gunicorn requests

mkdir -p "$SUPERSET_HOME"
cp "$ROOT/superset/superset_config.py" "$SUPERSET_CONFIG_PATH"
bash "$ROOT/superset/superset_ctl.sh" init
bash "$ROOT/superset/superset_ctl.sh" start
"$SUPERSET_VENV/bin/python" "$ROOT/superset/bootstrap_dashboards.py"
echo "OK — Superset http://localhost:8089 (admin / admin)"
