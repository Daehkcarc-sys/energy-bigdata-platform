#!/usr/bin/env bash
# Reference VM — step 8: Hive 4.0.1 (Java 8) + Tez 0.10.4, metastore in MySQL, HiveServer2 on :10000.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
source "$HERE/env.sh"
source "$HERE/lib.sh"

install_archive "apache-hive-$HIVE_VERSION-bin.tar.gz" "apache-hive-$HIVE_VERSION-bin" "$HIVE_HOME"
install_archive "apache-tez-$TEZ_VERSION-bin.tar.gz" "apache-tez-$TEZ_VERSION-bin" "$TEZ_HOME"

# --- Tez: libraries on HDFS, used by every Tez container --------------------------------
hdfs dfs -mkdir -p /apps/tez
hdfs dfs -test -e /apps/tez/tez.tar.gz || hdfs dfs -put "$TEZ_HOME/share/tez.tar.gz" /apps/tez/
mkdir -p "$TEZ_CONF_DIR"
cp "$HERE/conf/tez/tez-site.xml" "$TEZ_CONF_DIR/tez-site.xml"

# --- Hive configuration ------------------------------------------------------------------
sed -e "s|__USER__|$USER|g" "$HERE/conf/hive/hive-site.xml" > "$HIVE_CONF_DIR/hive-site.xml"
cp "$HERE/conf/tez/tez-site.xml" "$HIVE_CONF_DIR/tez-site.xml"
cat > "$HIVE_CONF_DIR/hive-env.sh" <<EOF
export JAVA_HOME=$JAVA8_HOME
export HADOOP_HOME=$HADOOP_HOME
export HIVE_CONF_DIR=$HIVE_CONF_DIR
export HADOOP_HEAPSIZE=1024
export HADOOP_CLASSPATH=\${HADOOP_CLASSPATH}:$TEZ_CONF_DIR:$TEZ_HOME/*:$TEZ_HOME/lib/*
EOF

# MySQL driver for the metastore
cp "$BIGDATA_DOWNLOADS"/mysql-connector-j-*.jar "$HIVE_HOME/lib/"

# Guava conflict: Hive ships an old Guava, Hadoop 3.3.6 needs 27
# (symptom: NoSuchMethodError com.google.common.base.Preconditions.checkArgument)
HADOOP_GUAVA=$(ls "$HADOOP_HOME"/share/hadoop/common/lib/guava-*.jar | head -1)
mkdir -p "$HIVE_HOME/lib-removed"
for jar in "$HIVE_HOME"/lib/guava-*.jar; do
  [ "$(basename "$jar")" = "$(basename "$HADOOP_GUAVA")" ] && continue
  [ -e "$jar" ] && mv "$jar" "$HIVE_HOME/lib-removed/" && echo "removed $(basename "$jar")"
done
cp -n "$HADOOP_GUAVA" "$HIVE_HOME/lib/"
# duplicate SLF4J binding with Hadoop (noise only)
for jar in "$HIVE_HOME"/lib/log4j-slf4j-impl-*.jar; do [ -e "$jar" ] && mv "$jar" "$HIVE_HOME/lib-removed/"; done

# --- HDFS folders + metastore schema -----------------------------------------------------
hdfs dfs -mkdir -p /user/hive/warehouse /tmp/hive
hdfs dfs -chmod 1777 /tmp/hive
hdfs dfs -chmod g+w /user/hive/warehouse
if ! "$HIVE_HOME/bin/schematool" -dbType mysql -info >/dev/null 2>&1; then
  "$HIVE_HOME/bin/schematool" -dbType mysql -initSchema
fi

bash "$ROOT/hive/hive_ctl.sh" start
bash "$ROOT/hive/hive_ctl.sh" ddl
echo "OK — HiveServer2 jdbc:hive2://localhost:10000/energy (web UI :10002). Next: 09_airflow.sh"
