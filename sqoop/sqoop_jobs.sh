#!/usr/bin/env bash
# Flux 3 — Sqoop, both directions (cahier des charges §6.5, §11.4)
#   sqoop_jobs.sh create        create the 4 saved incremental import jobs (MySQL -> HDFS)
#   sqoop_jobs.sh import [t..]  run them (all tables, or the ones given: regions tariffs households meters)
#   sqoop_jobs.sh export        export the daily KPIs (HDFS -> MySQL energy_kpi_daily)
#   sqoop_jobs.sh list          list saved jobs and their last imported value
#
# Saved jobs (--incremental lastmodified --check-column updated_at) remember the last
# import time in the Sqoop metastore (~/.sqoop): the next run copies only new or modified
# rows and merges them into the existing HDFS folder (--merge-key).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/infra/vm/env.sh"
export JAVA_HOME=$JAVA8_HOME
export HBASE_HOME=$BIGDATA_HOME/.none/hbase HCAT_HOME=$BIGDATA_HOME/.none/hcatalog
export ACCUMULO_HOME=$BIGDATA_HOME/.none/accumulo ZOOKEEPER_HOME=$BIGDATA_HOME/.none/zookeeper

JDBC="jdbc:mysql://localhost:3306/$MYSQL_DB"
AUTH=(--username "$MYSQL_ETL_USER" --password-file /user/etl/.mysql.pwd)
SQOOP="$SQOOP_HOME/bin/sqoop"
# table|merge key|split options
TABLES=(
  "regions|region_id|-m 1"
  "tariffs|tariff_type|-m 1"
  "households|household_id|-m 1"
  "meters|meter_num|--split-by meter_num -m 2"
)

create_jobs() {
  for entry in "${TABLES[@]}"; do
    IFS='|' read -r table key split <<< "$entry"
    "$SQOOP" job --delete "imp_$table" >/dev/null 2>&1 || true
    # shellcheck disable=SC2086
    "$SQOOP" job --create "imp_$table" -- import \
      --connect "$JDBC" "${AUTH[@]}" --table "$table" \
      --target-dir "/datalake/raw/$table" $split \
      --incremental lastmodified --check-column updated_at --merge-key "$key" \
      --fields-terminated-by ',' --null-string '\\N' --null-non-string '\\N'
    echo "job imp_$table created"
  done
}

run_imports() {
  local wanted=("$@")
  [ ${#wanted[@]} -eq 0 ] && wanted=(regions tariffs households meters)
  for table in "${wanted[@]}"; do
    echo "=== sqoop job --exec imp_$table"
    "$SQOOP" job --exec "imp_$table"
    echo "rows in /datalake/raw/$table: $(hdfs dfs -cat "/datalake/raw/$table/part-*" | wc -l)"
  done
}

run_export() {
  hdfs dfs -test -d /datalake/analytics/energy_kpi_daily_csv \
    || { echo "nothing to export: run the Spark daily batch first"; exit 1; }
  "$SQOOP" export --connect "$JDBC" "${AUTH[@]}" --table energy_kpi_daily \
    --columns "day,region_id,region_name,households,total_kwh,avg_kwh_per_household,peak_kwh,readings_received,readings_expected,availability_rate,invalid_readings,gateway_errors,disconnections,threshold_alerts,computed_at" \
    --export-dir /datalake/analytics/energy_kpi_daily_csv --input-fields-terminated-by ',' \
    --input-null-string '\\N' --input-null-non-string '\\N' \
    --update-key day,region_id --update-mode allowinsert -m 1
  mysql "$MYSQL_DB" -e "SELECT COUNT(*) AS rows_in_energy_kpi_daily, MIN(day), MAX(day) FROM energy_kpi_daily"
}

case "${1:-}" in
  create) create_jobs ;;
  import) shift; run_imports "$@" ;;
  export) run_export ;;
  list)   for entry in "${TABLES[@]}"; do t=${entry%%|*}
            echo "imp_$t: last value = $("$SQOOP" job --show "imp_$t" 2>/dev/null | grep 'incremental.last.value' | cut -d= -f2-)"
          done ;;
  *) echo "usage: $0 create|import [tables]|export|list"; exit 2 ;;
esac
