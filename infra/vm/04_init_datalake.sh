#!/usr/bin/env bash
# Create the HDFS data lake layout (cahier des charges §11.1). Idempotent.
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/env.sh"

# /datalake/raw/{households,meters,regions,tariffs} are NOT created here: a first
# (non-incremental) Sqoop import refuses an existing --target-dir — Sqoop creates them.
hdfs dfs -mkdir -p \
  /datalake/raw/meter_readings /datalake/raw/meter_logs \
  /datalake/curated /datalake/analytics/realtime \
  /checkpoints /user/"$USER" /user/etl /tmp
hdfs dfs -chmod 1777 /tmp
# copy of the tariff thresholds used by the alert job until Sqoop imports `tariffs`
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
if [ -f "$ROOT/data/seeds/tariffs.csv" ]; then
  hdfs dfs -mkdir -p /datalake/reference
  hdfs dfs -put -f "$ROOT/data/seeds/tariffs.csv" /datalake/reference/tariffs.csv
fi
hdfs dfs -ls -R /datalake | head -40
