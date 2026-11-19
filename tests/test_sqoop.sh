#!/usr/bin/env bash
# Sqoop tests: JDBC connection to MySQL energy_db, import MySQL -> HDFS (row counts),
# incremental import (only modified rows), export HDFS -> MySQL and idempotent re-export.
source "$(dirname "$0")/lib_test.sh"
export JAVA_HOME=$JAVA8_HOME
export HBASE_HOME=$BIGDATA_HOME/.none/hbase HCAT_HOME=$BIGDATA_HOME/.none/hcatalog
export ACCUMULO_HOME=$BIGDATA_HOME/.none/accumulo ZOOKEEPER_HOME=$BIGDATA_HOME/.none/zookeeper
SQOOP="$SQOOP_HOME/bin/sqoop"; JOBS="$ROOT/sqoop/sqoop_jobs.sh"
JDBC="jdbc:mysql://localhost:3306/$MYSQL_DB"
AUTH=(--username "$MYSQL_ETL_USER" --password-file /user/etl/.mysql.pwd)
TMP=$(mktemp -d)
header "TEST SQOOP $SQOOP_VERSION (MySQL $(mysql -N -e 'SELECT VERSION()' 2>/dev/null), base $MYSQL_DB)"

mysql_count() { mysql -N "$MYSQL_DB" -e "SELECT COUNT(*) FROM $1"; }
hdfs_count()  { hdfs dfs -cat "/datalake/raw/$1/part-*" 2>/dev/null | wc -l; }

step "1. Connexion JDBC (MySQL Connector/J) et mot de passe lu dans HDFS (droits 400)"
tables=$("$SQOOP" list-tables --connect "$JDBC" "${AUTH[@]}" 2>/dev/null | tr '\n' ' ')
[[ "$tables" == *meters* && "$tables" == *energy_kpi_daily* ]] && pass "tables vues par Sqoop : $tables" || fail "list-tables : '$tables'"
perm=$(hdfs dfs -ls /user/etl/.mysql.pwd 2>/dev/null | awk '{print $1}')
check_eq "droits du fichier de mot de passe" "-r--------" "$perm"

step "2. Import MySQL -> HDFS : même nombre de lignes des deux côtés"
bash "$JOBS" import > "$TMP/import.log" 2>&1
for t in regions tariffs households meters; do
  check_eq "$t : MySQL = HDFS /datalake/raw/$t" "$(mysql_count $t)" "$(hdfs_count $t)"
done
"$SQOOP" job --show imp_meters 2>/dev/null | grep -qE "split.by.col = meter_num|db.split.column = meter_num" \
  && pass "imp_meters parallélisé : --split-by meter_num -m 2" || log "  [INFO] colonne de découpage non affichée"

step "3. Import incrémental (lastmodified) : seules les lignes modifiées sont relues"
sleep 1
mysql "$MYSQL_DB" < "$ROOT/mysql/demo_update_meters.sql" > /dev/null
bash "$JOBS" import meters > "$TMP/incr.log" 2>&1
retrieved=$(grep -o "Retrieved [0-9]* records" "$TMP/incr.log" | head -1 | grep -o "[0-9]*")
check_eq "lignes relues par l'import incrémental" 2 "${retrieved:-?}"
check_eq "meters dans HDFS après fusion (--merge-key, pas de doublon)" "$(mysql_count meters)" "$(hdfs_count meters)"
check_eq "statut MAINTENANCE visible dans HDFS" 2 "$(hdfs dfs -cat '/datalake/raw/meters/part-*' | grep -c MAINTENANCE)"
mysql "$MYSQL_DB" -e "UPDATE meters SET status='ACTIVE' WHERE status='MAINTENANCE'"   # back to normal
bash "$JOBS" import meters > /dev/null 2>&1

step "4. Export HDFS -> MySQL (energy_kpi_daily) puis ré-export idempotent (upsert)"
if hdfs dfs -test -d /datalake/analytics/energy_kpi_daily_csv; then
  csv_rows=$(hdfs dfs -cat "/datalake/analytics/energy_kpi_daily_csv/part-*" | grep -c .)
  bash "$JOBS" export > "$TMP/export.log" 2>&1
  check_eq "lignes exportées dans MySQL" "$csv_rows" "$(mysql_count energy_kpi_daily)"
  bash "$JOBS" export > /dev/null 2>&1
  check_eq "après un 2e export (update-key day,region_id)" "$csv_rows" "$(mysql_count energy_kpi_daily)"
else
  log "  [SKIP] pas encore d'indicateurs : lancer spark/batch/run_batch.sh"
fi
rm -rf "$TMP"
summary SQOOP
