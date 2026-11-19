#!/usr/bin/env bash
# Kafka tests: broker (KRaft), topics, producer -> consumer, consumer groups, key ordering,
# replay (retention), and end to end Kafka -> Spark -> HDFS when the streaming jobs run.
source "$(dirname "$0")/lib_test.sh"
export JAVA_HOME=$JAVA17_HOME
B=localhost:9092; K=$KAFKA_HOME/bin; N=100; TOPIC="test_kafka_$TEST_ID"
header "TEST KAFKA $KAFKA_VERSION"

step "1. Broker joignable et quorum KRaft (sans ZooKeeper)"
if "$K/kafka-broker-api-versions.sh" --bootstrap-server $B >/dev/null 2>&1; then pass "broker localhost:9092 répond"; else fail "broker injoignable"; fi
leader=$("$K/kafka-metadata-quorum.sh" --bootstrap-server $B describe --status 2>/dev/null | awk -F: '/LeaderId/ {gsub(/ /,"",$2); print $2}')
[ -n "$leader" ] && pass "contrôleur KRaft actif (LeaderId=$leader)" || fail "pas de leader KRaft"

step "2. Topics du projet"
parts=$("$K/kafka-topics.sh" --bootstrap-server $B --describe --topic meter_readings 2>/dev/null | grep -c "Partition: ")
check_eq "meter_readings : partitions" 3 "$parts"
parts=$("$K/kafka-topics.sh" --bootstrap-server $B --describe --topic energy_alerts 2>/dev/null | grep -c "Partition: ")
check_eq "energy_alerts : partitions" 1 "$parts"

step "3. Producteur -> consommateur ($N messages sur un topic de test)"
"$K/kafka-topics.sh" --bootstrap-server $B --create --topic "$TOPIC" --partitions 3 --replication-factor 1 >/dev/null
for i in $(seq 1 $N); do echo "MTR00000$((i % 5)):{\"test\":\"$TEST_ID\",\"n\":$i}"; done |
  "$K/kafka-console-producer.sh" --bootstrap-server $B --topic "$TOPIC" \
    --property parse.key=true --property key.separator=: >/dev/null 2>&1
got=$("$K/kafka-console-consumer.sh" --bootstrap-server $B --topic "$TOPIC" --group "g1_$TEST_ID" \
      --from-beginning --timeout-ms 15000 2>/dev/null | grep -c "$TEST_ID")
check_eq "messages reçus par le consommateur" $N "$got"

step "4. Groupe de consommateurs : offsets validés, retard (lag) nul"
lag=$("$K/kafka-consumer-groups.sh" --bootstrap-server $B --describe --group "g1_$TEST_ID" 2>/dev/null |
      awk '$1 ~ /^g1_/ {s += $6} END {print s+0}')
check_eq "lag total du groupe" 0 "$lag"

step "5. Même clé -> même partition (ordre garanti par compteur)"
spread=$("$K/kafka-console-consumer.sh" --bootstrap-server $B --topic "$TOPIC" --from-beginning \
         --timeout-ms 15000 --property print.key=true --property print.partition=true 2>/dev/null |
         awk '{ p = ""; k = ""
                for (i = 1; i <= NF; i++) { if ($i ~ /^Partition:/) p = $i; if ($i ~ /^MTR0/) k = $i }
                print k, p }' | sort -u | awk '{print $1}' | sort | uniq -d | wc -l)
check_eq "clés présentes dans plusieurs partitions" 0 "$spread"

step "6. Relecture : un second groupe relit tout l'historique (journal conservé)"
got2=$("$K/kafka-console-consumer.sh" --bootstrap-server $B --topic "$TOPIC" --group "g2_$TEST_ID" \
       --from-beginning --timeout-ms 15000 2>/dev/null | grep -c "$TEST_ID")
check_eq "messages relus par un groupe indépendant" $N "$got2"
"$K/kafka-topics.sh" --bootstrap-server $B --delete --topic "$TOPIC" >/dev/null 2>&1

step "7. Bout en bout : producteur Python -> Kafka -> Spark (raw) -> HDFS"
if bash "$ROOT/infra/vm/run_streaming.sh" status | grep -q "energy-raw-archiver RUNNING"; then
  mid="MTRTEST$(date +%S)"
  "$PROJECT_VENV/bin/python" "$ROOT/producer/send_test_reading.py" --meter-id "$mid" \
    --household-id "MACTEST" --kwh 0.42 >/dev/null
  found=0
  for _ in $(seq 1 12); do
    sleep 10
    found=$(hdfs dfs -cat "/datalake/raw/meter_readings/dt=*/part-*" 2>/dev/null | grep -c "\"$mid\"")
    [ "$found" -ge 1 ] && break
  done
  check_eq "mesure de test retrouvée dans /datalake/raw/meter_readings" 1 "$found"
else
  log "  [SKIP] raw_archiver arrêté (infra/vm/run_streaming.sh start pour ce test)"
fi
summary KAFKA
