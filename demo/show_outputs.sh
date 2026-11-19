#!/usr/bin/env bash
# "What does each tool produce?" — prints, tool by tool, where its output lives,
# how much there is, and a few real records. Run on the VM after a demo replay.
#   demo/show_outputs.sh [kafka|flume|sqoop|spark|hive|airflow|superset]
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/infra/vm/env.sh"
B=localhost:9092

h()   { echo; printf '\033[1;36m### %s\033[0m\n' "$*"; }
kv()  { printf '  %-22s %s\n' "$1" "$2"; }
cmd() { printf '\033[1;32m$ %s\033[0m\n' "$*"; bash -c "source $ROOT/infra/vm/env.sh; $*" 2>/dev/null; }
k()   { JAVA_HOME=$JAVA17_HOME "$KAFKA_HOME/bin/$1" "${@:2}" 2>/dev/null; }
hive_q() { JAVA_HOME=$JAVA8_HOME "$HIVE_HOME/bin/beeline" -u jdbc:hive2://localhost:10000/energy -n "$USER" \
           --silent=true --showWarnings=false --outputformat=table -e "$1" 2>/dev/null; }

show_kafka() {
  h "KAFKA $KAFKA_VERSION — entrée : producteur Python (London Smart Meter) ; sortie : topics"
  kv "Sortie" "topics meter_readings (3 partitions) et energy_alerts (1 partition)"
  kv "Messages stockés" "$(k kafka-get-offsets.sh --bootstrap-server $B --topic meter_readings | awk -F: '{s+=$3} END {print s+0}') mesures, $(k kafka-get-offsets.sh --bootstrap-server $B --topic energy_alerts | awk -F: '{s+=$3} END {print s+0}') alertes"
  kv "Consommateurs" "$(k kafka-consumer-groups.sh --bootstrap-server $B --list | tr '\n' ' ')"
  cmd "JAVA_HOME=\$JAVA17_HOME kafka-console-consumer.sh --bootstrap-server $B --topic meter_readings --from-beginning --max-messages 2"
  cmd "JAVA_HOME=\$JAVA17_HOME kafka-console-consumer.sh --bootstrap-server $B --topic energy_alerts --from-beginning --max-messages 2"
}

show_flume() {
  h "FLUME $FLUME_VERSION — entrée : /var/log/energy-gateway/*.log ; sortie : HDFS /datalake/raw/meter_logs"
  kv "Fichiers HDFS" "$(hdfs dfs -ls -R /datalake/raw/meter_logs 2>/dev/null | grep -c '\.json$') fichiers fermés"
  kv "Lignes de log" "$(hdfs dfs -cat '/datalake/raw/meter_logs/dt=*/gateway*' 2>/dev/null | wc -l)"
  cmd "hdfs dfs -ls -R /datalake/raw/meter_logs | tail -3"
  echo "  Répartition par type d'événement :"
  hdfs dfs -cat '/datalake/raw/meter_logs/dt=*/gateway*' 2>/dev/null | grep -o '"event_type": *"[a-z_]*"' |
    sort | uniq -c | sort -rn | sed 's/^/    /'
  cmd "hdfs dfs -cat '/datalake/raw/meter_logs/dt=*/gateway*' | grep -m1 connection_lost"
}

show_sqoop() {
  h "SQOOP $SQOOP_VERSION — MySQL energy_db <-> HDFS"
  for t in regions tariffs households meters; do
    kv "import $t" "MySQL $(mysql -N "$MYSQL_DB" -e "SELECT COUNT(*) FROM $t") lignes -> HDFS $(hdfs dfs -cat "/datalake/raw/$t/part-*" 2>/dev/null | wc -l) lignes (/datalake/raw/$t)"
  done
  cmd "hdfs dfs -cat '/datalake/raw/meters/part-*' | head -3"
  kv "export" "/datalake/analytics/energy_kpi_daily_csv -> MySQL energy_kpi_daily ($(mysql -N "$MYSQL_DB" -e 'SELECT COUNT(*) FROM energy_kpi_daily') lignes)"
  cmd "mysql $MYSQL_DB -e 'SELECT day, region_name, total_kwh, availability_rate FROM energy_kpi_daily ORDER BY day LIMIT 4'"
}

show_spark() {
  h "SPARK $SPARK_VERSION — streaming (Kafka) et batch quotidien"
  kv "raw_archiver" "/datalake/raw/meter_readings : $(hdfs dfs -cat '/datalake/raw/meter_readings/dt=*/part-*' 2>/dev/null | wc -l) lignes JSON"
  for d in realtime/energy_kpi_5min realtime/meter_kpi_5min realtime/energy_alerts; do
    kv "realtime_kpis" "/datalake/analytics/$d ($(hdfs dfs -du -s -h /datalake/analytics/$d 2>/dev/null | awk '{print $1 $2}'))"
  done
  for d in curated/meter_readings curated/gateway_events analytics/consumption_daily_household analytics/consumption_daily_region analytics/consumption_hourly analytics/anomalies analytics/gateway_daily analytics/energy_kpi_daily; do
    kv "daily_batch" "/datalake/$d ($(hdfs dfs -du -s -h /datalake/$d 2>/dev/null | awk '{print $1 $2}'))"
  done
}

show_hive() {
  h "HIVE $HIVE_VERSION — tables SQL sur le lac (aucune copie)"
  hive_q "SHOW TABLES"
  hive_q "SELECT anomaly_type, COUNT(*) AS n, ROUND(MAX(consumption_kwh),2) AS max_kwh FROM anomalies GROUP BY anomaly_type"
  hive_q "SELECT alert_type, COUNT(*) AS n FROM rt_energy_alerts GROUP BY alert_type"
}

show_airflow() {
  h "AIRFLOW $AIRFLOW_VERSION — DAG energy_daily_pipeline"
  "$AIRFLOW_VENV/bin/airflow" dags list-runs energy_daily_pipeline -o table 2>/dev/null | head -6
  kv "Graphe" "http://localhost:8080/dags/energy_daily_pipeline"
}

show_superset() {
  h "SUPERSET $SUPERSET_VERSION — restitution"
  kv "Temps réel" "http://localhost:8089/superset/dashboard/energie-temps-reel/  (rafraîchi toutes les 30 s)"
  kv "Analyse" "http://localhost:8089/superset/dashboard/energie-analyse/"
  kv "Connexion" "admin / admin — base « Hive energy » = hive://localhost:10000/energy"
}

case "${1:-all}" in
  all) show_kafka; show_flume; show_sqoop; show_spark; show_hive; show_airflow; show_superset ;;
  kafka|flume|sqoop|spark|hive|airflow|superset) "show_$1" ;;
  *) echo "usage: $0 [all|kafka|flume|sqoop|spark|hive|airflow|superset]"; exit 2 ;;
esac
