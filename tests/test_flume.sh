#!/usr/bin/env bash
# Flume tests: configuration, delivery to HDFS, and fault tolerance (agent stopped while
# logs keep being written: TAILDIR position file + file channel => nothing lost, no duplicate).
source "$(dirname "$0")/lib_test.sh"
N=50; LOGFILE=/var/log/energy-gateway/gateway-test.log; CONF="$ROOT/flume/energy_logs.conf"
header "TEST FLUME $FLUME_VERSION"

count_hdfs() {  # closed files only (in-progress files start with "_")
  hdfs dfs -cat "/datalake/raw/meter_logs/dt=*/gateway*" 2>/dev/null | grep -c "\"$TEST_ID\""
}
wait_hdfs() {   # wait until HDFS holds $1 test lines (roll every 60 s)
  local want=$1 got=0
  for _ in $(seq 1 24); do got=$(count_hdfs); [ "$got" -ge "$want" ] && break; sleep 10; done
  echo "$got"
}
write_lines() {  # first last
  for i in $(seq "$1" "$2"); do
    printf '{"event_type":"measurement_received","log_level":"INFO","event_ts":"%s","meter_id":"MTRTEST","household_id":"MACTEST","status":"OK","source":"%s","n":%d}\n' \
      "$(date -u +%FT%T.000Z)" "$TEST_ID" "$i" >> "$LOGFILE"
  done
}

step "1. Configuration de l'agent agent1"
grep -q "src1.type = TAILDIR" "$CONF" && pass "source TAILDIR (suit les fichiers, mémorise sa position)" || fail "source"
grep -q "ch1.type = file" "$CONF"     && pass "channel file (tampon sur disque)" || fail "channel"
grep -q "hdfs1.type = hdfs" "$CONF"   && pass "sink HDFS -> /datalake/raw/meter_logs/dt=AAAA-MM-JJ" || fail "sink"
bash "$ROOT/flume/flume_ctl.sh" status | grep -q RUNNING || bash "$ROOT/flume/flume_ctl.sh" start
sleep 5
bash "$ROOT/flume/flume_ctl.sh" status | grep -q RUNNING && pass "agent démarré" || fail "agent arrêté"

step "2. Livraison : $N lignes écrites dans $LOGFILE -> HDFS"
write_lines 1 $N
check_eq "lignes de test arrivées dans HDFS" $N "$(wait_hdfs $N)"

step "3. Tolérance aux pannes : agent arrêté pendant l'écriture de $N lignes"
bash "$ROOT/flume/flume_ctl.sh" stop >/dev/null
write_lines $((N + 1)) $((2 * N))
log "  agent arrêté, $N lignes écrites pendant la panne ; redémarrage"
bash "$ROOT/flume/flume_ctl.sh" start >/dev/null
check_eq "lignes dans HDFS après reprise (aucune perte, aucun doublon)" $((2 * N)) "$(wait_hdfs $((2 * N)))"

step "4. Fichier de position TAILDIR"
grep -q "gateway-test.log" "$BIGDATA_DATA/flume/taildir_position.json" 2>/dev/null \
  && pass "position mémorisée : $(grep -o '"pos":[0-9]*' "$BIGDATA_DATA/flume/taildir_position.json" | tail -1)" \
  || fail "fichier de position absent"
summary FLUME
