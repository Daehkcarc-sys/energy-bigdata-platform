#!/usr/bin/env bash
# Run the daily Spark batch on the VM (called by the Airflow DAG, or by hand).
#   spark/batch/run_batch.sh            -> YARN (shows the job in the YARN UI :8088)
#   SPARK_MASTER=local[2] spark/batch/run_batch.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
source "$ROOT/infra/vm/env.sh"
export JAVA_HOME=$JAVA17_HOME

REF_ARGS=()
# before the first Sqoop import, fall back on the seed CSVs
hdfs dfs -test -d /datalake/raw/meters 2>/dev/null || REF_ARGS=(--reference-from-seeds "file://$ROOT/data/seeds")

"$SPARK_HOME/bin/spark-submit" \
  --master "${SPARK_MASTER:-yarn}" --deploy-mode client \
  --name energy-daily-batch \
  --driver-memory 1g --executor-memory 1g --num-executors 1 --executor-cores 2 \
  "$ROOT/spark/batch/daily_batch.py" --base hdfs://localhost:9000 "${REF_ARGS[@]}"
