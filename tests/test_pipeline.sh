#!/usr/bin/env bash
# End-to-end consistency: Kafka = HDFS raw = Hive, analytics zone = MySQL export, Airflow DAG valid.
source "$(dirname "$0")/lib_test.sh"
header "TEST CHAÎNE COMPLÈTE"
hive_q() { "$HIVE_HOME/bin/beeline" -u jdbc:hive2://localhost:10000/energy -n "$USER" --silent=true \
           --showHeader=false --outputformat=tsv2 -e "$1" 2>/dev/null | tail -1; }

step "1. Kafka -> HDFS : audit des messages (principe Chaperone d'Uber)"
if out=$("$PROJECT_VENV/bin/python" "$ROOT/tools/audit_counts.py" 2>&1); then pass "$(echo "$out" | tail -1)"
else fail "$(echo "$out" | tail -1)"; fi
log "$(echo "$out" | head -2 | sed 's/^/    /')"

step "2. HDFS -> Hive : tables externes lisibles"
JAVA_HOME=$JAVA8_HOME bash "$ROOT/hive/hive_ctl.sh" repair >/dev/null 2>&1
hdfs_lines=$(hdfs dfs -cat "/datalake/raw/meter_readings/dt=*/part-*" 2>/dev/null | wc -l)
check_eq "raw_meter_readings : lignes HDFS = COUNT(*) Hive" "$hdfs_lines" "$(hive_q 'SELECT COUNT(*) FROM raw_meter_readings')"
for t in ref_meters raw_meter_logs curated_meter_readings anomalies; do
  n=$(hive_q "SELECT COUNT(*) FROM $t"); [ "${n:-0}" -gt 0 ] 2>/dev/null && pass "$t : $n lignes" || fail "$t vide ou illisible"
done

step "3. Indicateurs : Hive (analytics) = MySQL (sqoop export)"
check_eq "energy_kpi_daily : Hive = MySQL" "$(hive_q 'SELECT COUNT(*) FROM energy_kpi_daily')" \
  "$(mysql -N "$MYSQL_DB" -e 'SELECT COUNT(*) FROM energy_kpi_daily')"

step "4. Airflow : DAG chargé sans erreur"
export AIRFLOW__CORE__DAGS_FOLDER=$AIRFLOW_HOME/dags
errors=$("$AIRFLOW_VENV/bin/airflow" dags list-import-errors -o plain 2>/dev/null | grep -vc "No data found")
check_eq "erreurs d'import de DAG" 0 "$errors"
"$AIRFLOW_VENV/bin/airflow" dags list -o plain 2>/dev/null | grep -q energy_daily_pipeline \
  && pass "DAG energy_daily_pipeline présent" || fail "DAG absent"
summary CHAINE
