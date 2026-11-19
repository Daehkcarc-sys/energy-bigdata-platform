#!/usr/bin/env bash
# Version of every component, read from the installed binaries (not from the docs).
source "$(dirname "$0")/lib_test.sh"
header "Versions installées"

v() { printf "  %-14s %s\n" "$1" "$2" | tee -a "$RESULT_LOG"; }
v "Ubuntu"       "$(lsb_release -ds 2>/dev/null || grep PRETTY /etc/os-release | cut -d= -f2)"
v "Java 8"       "$("$JAVA8_HOME/bin/java" -version 2>&1 | head -1)"
v "Java 17"      "$("$JAVA17_HOME/bin/java" -version 2>&1 | head -1)"
v "Hadoop"       "$(hadoop version 2>/dev/null | head -1)"
v "Kafka"        "$(JAVA_HOME=$JAVA17_HOME "$KAFKA_HOME/bin/kafka-topics.sh" --version 2>/dev/null | head -1) (KRaft)"
v "Flume"        "$(JAVA_HOME=$JAVA8_HOME "$FLUME_HOME/bin/flume-ng" version 2>/dev/null | head -1)"
v "Sqoop"        "$(JAVA_HOME=$JAVA8_HOME "$SQOOP_HOME/bin/sqoop" version 2>/dev/null | grep -m1 '^Sqoop')"
v "MySQL"        "$(mysql --version 2>/dev/null)"
v "JDBC MySQL"   "$(ls "$SQOOP_HOME"/lib/mysql-connector-j-*.jar 2>/dev/null | xargs -n1 basename)"
v "Spark"        "$(JAVA_HOME=$JAVA17_HOME "$SPARK_HOME/bin/spark-submit" --version 2>&1 | grep -m1 -o 'version [0-9.]*')"
v "Hive"         "$(JAVA_HOME=$JAVA8_HOME "$HIVE_HOME/bin/hive" --version 2>/dev/null | grep -m1 '^Hive')"
v "Tez"          "$(ls "$TEZ_HOME"/tez-api-*.jar 2>/dev/null | xargs -n1 basename)"
v "Airflow"      "$("$AIRFLOW_VENV/bin/airflow" version 2>/dev/null | tail -1)"
v "Superset"     "$("$SUPERSET_VENV/bin/pip" show apache-superset 2>/dev/null | grep ^Version)"
v "Python"       "$("$PROJECT_VENV/bin/python" --version 2>&1)"
