#!/usr/bin/env bash
# Reference VM — step 3: Spark 4.1.4 (Java 17), reads/writes HDFS, can run on YARN.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/env.sh"
source "$HERE/lib.sh"

install_archive "spark-$SPARK_VERSION-bin-hadoop3.tgz" "spark-$SPARK_VERSION-bin-hadoop3" "$SPARK_HOME"

cat > "$SPARK_HOME/conf/spark-env.sh" <<EOF
export JAVA_HOME=$JAVA17_HOME
export HADOOP_CONF_DIR=$HADOOP_CONF_DIR
export PYSPARK_PYTHON=$PROJECT_VENV/bin/python
export PYSPARK_DRIVER_PYTHON=$PROJECT_VENV/bin/python
EOF

# YARN NodeManager runs on Java 8: Spark 4 containers must be told to use Java 17
cat > "$SPARK_HOME/conf/spark-defaults.conf" <<EOF
spark.yarn.appMasterEnv.JAVA_HOME   $JAVA17_HOME
spark.executorEnv.JAVA_HOME         $JAVA17_HOME
spark.yarn.appMasterEnv.PYSPARK_PYTHON $PROJECT_VENV/bin/python
spark.executorEnv.PYSPARK_PYTHON    $PROJECT_VENV/bin/python
spark.sql.session.timeZone          UTC
spark.driver.memory                 1g
spark.executor.memory               1g
EOF

# Pre-download the Kafka connector once (avoids a network wait during the demo)
JAVA_HOME=$JAVA17_HOME "$SPARK_HOME/bin/spark-submit" --packages "$SPARK_KAFKA_PKG" \
  --class org.apache.spark.examples.SparkPi "$SPARK_HOME"/examples/jars/spark-examples_*.jar 2 2>&1 | grep -E "Pi is|ERROR" || true

bash "$HERE/04_init_datalake.sh"
echo "OK — Spark ready. Run the jobs with infra/vm/run_streaming.sh"
