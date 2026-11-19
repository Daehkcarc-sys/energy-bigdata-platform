#!/usr/bin/env bash
# Reference VM — step 7: Sqoop 1.4.7 (Java 8) + MySQL Connector/J, connected to MySQL energy_db.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
source "$HERE/env.sh"
source "$HERE/lib.sh"

install_archive "sqoop-$SQOOP_VERSION.bin__hadoop-2.6.0.tar.gz" "sqoop-$SQOOP_VERSION.bin__hadoop-2.6.0" "$SQOOP_HOME"

cat > "$SQOOP_HOME/conf/sqoop-env.sh" <<EOF
export JAVA_HOME=$JAVA8_HOME
export HADOOP_COMMON_HOME=$HADOOP_HOME
export HADOOP_MAPRED_HOME=$HADOOP_HOME
EOF
# silence the warnings about components we do not use
for d in hbase hcatalog accumulo zookeeper; do mkdir -p "$BIGDATA_HOME/.none/$d"; done
grep -q HCAT_HOME ~/.bashrc || cat >> ~/.bashrc <<EOF
export HBASE_HOME=$BIGDATA_HOME/.none/hbase HCAT_HOME=$BIGDATA_HOME/.none/hcatalog
export ACCUMULO_HOME=$BIGDATA_HOME/.none/accumulo ZOOKEEPER_HOME=$BIGDATA_HOME/.none/zookeeper
EOF

# JDBC driver + commons-lang 2.6 (else NoClassDefFoundError: org/apache/commons/lang/StringUtils)
cp "$BIGDATA_DOWNLOADS"/mysql-connector-j-*.jar "$SQOOP_HOME/lib/"
cp "$BIGDATA_DOWNLOADS/commons-lang-2.6.jar" "$SQOOP_HOME/lib/"

# MySQL password in a protected HDFS file: non-interactive runs (Airflow) never prompt.
# printf without newline: Sqoop reads the whole file, a trailing \n breaks the login.
hdfs dfs -mkdir -p /user/etl
printf '%s' "$MYSQL_ETL_PASSWORD" | hdfs dfs -put -f - /user/etl/.mysql.pwd
hdfs dfs -chmod 400 /user/etl/.mysql.pwd

"$SQOOP_HOME/bin/sqoop" list-tables --connect "jdbc:mysql://localhost:3306/$MYSQL_DB" \
  --username "$MYSQL_ETL_USER" --password-file /user/etl/.mysql.pwd 2>/dev/null

bash "$ROOT/sqoop/sqoop_jobs.sh" create
echo "OK — Sqoop connected to MySQL $MYSQL_DB. Next: 08_hive.sh"
