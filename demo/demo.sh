#!/usr/bin/env bash
# Scripted demonstration (cahier des charges §14). Every step explains, runs, then waits for Enter.
#   demo/demo.sh          all steps
#   demo/demo.sh 5        start at step 5
#   AUTO=1 demo/demo.sh   no pause (rehearsal)
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
source "$ROOT/infra/vm/env.sh"
source "$ROOT/infra/vm/lib.sh"
FROM=${1:-0}
SLOT=4                       # seconds per half-hour slot, same value for Kafka and Flume replays
STATE="$ROOT/demo/.persistence_before"
B=localhost:9092

title() { echo; printf '\033[1;36m=== Étape %s — %s\033[0m\n' "$1" "$2"; }
say()   { printf '\033[0;33m%s\033[0m\n' "$*"; }
run()   { printf '\033[1;32m$ %s\033[0m\n' "$*"; bash -c "source $ROOT/infra/vm/env.sh; $*"; }
pause() { [ "${AUTO:-0}" = 1 ] && return; read -rp $'\n[Entrée pour continuer] ' _; }
kafka() { JAVA_HOME=$JAVA17_HOME "$KAFKA_HOME/bin/$1" "${@:2}"; }

counts() {  # snapshot used by the persistence step
  echo "kafka_meter_readings=$(kafka kafka-get-offsets.sh --bootstrap-server $B --topic meter_readings 2>/dev/null | awk -F: '{s+=$3} END {print s+0}')"
  echo "hdfs_raw_readings=$(hdfs dfs -cat '/datalake/raw/meter_readings/dt=*/part-*' 2>/dev/null | wc -l)"
  echo "hdfs_raw_logs=$(hdfs dfs -cat '/datalake/raw/meter_logs/dt=*/gateway*' 2>/dev/null | wc -l)"
  echo "mysql_meters=$(mysql -N "$MYSQL_DB" -e 'SELECT COUNT(*) FROM meters')"
  echo "mysql_kpi_daily=$(mysql -N "$MYSQL_DB" -e 'SELECT COUNT(*) FROM energy_kpi_daily')"
}

step() { [ "$1" -ge "$FROM" ]; }

if step 0; then
  title 0 "Problématique et architecture"
  say "Comment collecter de façon fiable les mesures des compteurs (temps réel), les journaux"
  say "des passerelles et les données de référence dans un stockage distribué unique, puis les"
  say "croiser pour suivre la consommation et détecter les anomalies ?"
  say "  Kafka  -> mesures temps réel   | Flume -> logs des passerelles | Sqoop -> MySQL <-> HDFS"
  say "  HDFS (raw / curated / analytics) -> Spark (flux + lots) -> Hive -> Superset ; Airflow orchestre"
  say "Déploiement : une VM VirtualBox Ubuntu 22.04, Hadoop 3.3.6 pseudo-distribué (pas de Cloudera :"
  say "CDH/HDP ne sont plus distribués gratuitement ; installation manuelle = chaque outil est maîtrisé)."
  pause
fi

if step 1; then
  title 1 "Démarrage de la plateforme et versions des outils"
  run "bash $ROOT/platform.sh start"
  run "bash $ROOT/tests/versions.sh"
  pause
fi

if step 2; then
  title 2 "Kafka -> HDFS : producteur Python, deux consommateurs Spark indépendants"
  run "JAVA_HOME=$JAVA17_HOME kafka-topics.sh --bootstrap-server $B --describe --topic meter_readings | head -4"
  run "bash $ROOT/infra/vm/run_streaming.sh start"
  say "Attente du démarrage des deux jobs Spark (~40 s)…"; sleep 40
  say "Producteur : 1 créneau de 30 min toutes les $SLOT s (clé = meter_id), 200 compteurs."
  start_service demo-producer "$PROJECT_VENV/bin/python" "$ROOT/producer/meter_producer.py" \
    --input "$ROOT/data/meter_readings_subset.csv" --slot-seconds $SLOT --max-slots 120 \
    --silence-meter MTR000003 --silence-at-slot 30
  sleep 10
  run "JAVA_HOME=$JAVA17_HOME kafka-console-consumer.sh --bootstrap-server $B --topic meter_readings --max-messages 3 2>/dev/null"
  run "JAVA_HOME=$JAVA17_HOME kafka-consumer-groups.sh --bootstrap-server $B --list"
  say "Deux consommateurs indépendants lisent le même topic : raw_archiver (archivage HDFS) et realtime_kpis"
  say "(indicateurs). Spark ne valide pas ses offsets dans Kafka : il les garde dans son checkpoint (exactly-once),"
  say "c'est pourquoi seuls les consommateurs console apparaissent ci-dessus. Voir :4040 et :4041."
  sleep 30
  run "hdfs dfs -ls -R /datalake/raw/meter_readings | tail -4"
  pause
fi

if step 3; then
  title 3 "Flume -> HDFS : logs des passerelles"
  run "grep -vE '^#|^$' $ROOT/flume/energy_logs.conf | head -30"
  start_service demo-gateway-logs "$PROJECT_VENV/bin/python" "$ROOT/flume/generate_gateway_logs.py" \
    --output /var/log/energy-gateway/gateway-generator.log --slot-seconds $SLOT --max-slots 120
  run "sleep 8; tail -3 /var/log/energy-gateway/gateway-generator.log"
  say "Le sink HDFS ferme un fichier toutes les 60 s (fichier en cours préfixé par _)."
  run "sleep 60; hdfs dfs -ls -R /datalake/raw/meter_logs | tail -4"
  pause
fi

if step 4; then
  title 4 "Sqoop import MySQL -> HDFS, puis import incrémental"
  run "mysql $MYSQL_DB -e 'SELECT * FROM meters LIMIT 3; SELECT * FROM tariffs'"
  run "bash $ROOT/sqoop/sqoop_jobs.sh import meters 2>&1 | grep -E 'Retrieved|rows in|Transferred'"
  run "hdfs dfs -ls /datalake/raw/meters"
  say "Modification de 2 compteurs dans MySQL (updated_at avance automatiquement)…"
  run "mysql $MYSQL_DB < $ROOT/mysql/demo_update_meters.sql"
  run "bash $ROOT/sqoop/sqoop_jobs.sh import meters 2>&1 | grep -E 'Retrieved|rows in'"
  say "Seules les 2 lignes modifiées ont été relues (--incremental lastmodified + --merge-key)."
  run "hdfs dfs -cat '/datalake/raw/meters/part-*' | grep MAINTENANCE"
  run "mysql $MYSQL_DB -e \"UPDATE meters SET status='ACTIVE' WHERE status='MAINTENANCE'\""
  pause
fi

if step 5; then
  title 5 "Temps réel : indicateurs par fenêtre de 5 min et alertes"
  run "grep -A8 'window_start' $BIGDATA_LOGS/energy-realtime-kpis.log | tail -8"
  say "Injection d'une mesure de 4,5 kWh (seuil Std : 3,0 kWh par demi-heure)…"
  run "$PROJECT_VENV/bin/python $ROOT/producer/send_test_reading.py --meter-id MTR000002 --household-id MAC000002 --kwh 4.5"
  say "Attente du prochain déclenchement (30 s)…"; sleep 40
  run "JAVA_HOME=$JAVA17_HOME kafka-console-consumer.sh --bootstrap-server $B --topic energy_alerts --from-beginning --timeout-ms 8000 2>/dev/null | tail -4"
  say "MTR000003 a été rendu muet au créneau 30 : alerte NO_DATA après 2 minutes."
  pause
fi

if step 6; then
  title 6 "Tolérance aux pannes : Flume et Spark redémarrés sans perte"
  run "bash $ROOT/flume/flume_ctl.sh stop"
  say "Agent Flume arrêté pendant 30 s ; le générateur continue d'écrire…"; sleep 30
  run "bash $ROOT/flume/flume_ctl.sh start"
  run "bash $ROOT/infra/vm/run_streaming.sh stop"
  say "Jobs Spark arrêtés pendant 30 s ; le producteur continue d'envoyer dans Kafka…"; sleep 30
  run "bash $ROOT/infra/vm/run_streaming.sh start"
  say "Reprise depuis les checkpoints (offsets Kafka mémorisés dans HDFS)."
  pause
fi

if step 7; then
  title 7 "Orchestration Airflow : import Sqoop -> batch Spark -> Hive -> export Sqoop"
  say "Vue Graph : http://localhost:8080/dags/energy_daily_pipeline"
  run "bash $ROOT/airflow/airflow_ctl.sh run"
  pause
fi

if step 8; then
  title 8 "Export Sqoop et tableaux de bord"
  run "bash $ROOT/hive/hive_ctl.sh repair >/dev/null"
  run "mysql $MYSQL_DB -e 'SELECT day, region_name, total_kwh, availability_rate, invalid_readings, threshold_alerts FROM energy_kpi_daily ORDER BY day, region_id LIMIT 12'"
  say "Superset (admin / admin) :"
  say "  http://localhost:8089/superset/dashboard/energie-temps-reel/   (rafraîchi toutes les 30 s)"
  say "  http://localhost:8089/superset/dashboard/energie-analyse/"
  pause
fi

if step 9; then
  title 9 "Persistance : arrêt complet de la plateforme puis redémarrage"
  stop_service demo-producer; stop_service demo-gateway-logs
  sleep 40; counts | tee "$STATE"
  run "bash $ROOT/platform.sh stop"
  say "Tout est arrêté. Redémarrage…"
  run "bash $ROOT/platform.sh start core"
  run "bash $ROOT/hive/hive_ctl.sh start >/dev/null"
  counts > "$STATE.after"
  say "Avant / après redémarrage :"
  paste -d'  ' "$STATE" "$STATE.after"
  if diff -q "$STATE" "$STATE.after" >/dev/null; then say "=> données identiques : Kafka (rétention 7 j), HDFS, MySQL sont persistants."
  else say "=> différence détectée (voir ci-dessus)"; fi
  pause
fi

if step 10; then
  title 10 "Tests automatiques des outils (rapport dans tests/results/)"
  run "bash $ROOT/tests/run_all.sh"
fi
