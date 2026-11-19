#!/usr/bin/env bash
# Run every test; the full report is kept in tests/results/<date>.log
#   tests/run_all.sh            versions + Kafka + Flume + Sqoop + pipeline checks
#   tests/run_all.sh kafka      a single tool
DIR="$(cd "$(dirname "$0")" && pwd)"
status=0
run() { bash "$DIR/$1" || status=1; }
case "${1:-all}" in
  kafka)    run test_kafka.sh ;;
  flume)    run test_flume.sh ;;
  sqoop)    run test_sqoop.sh ;;
  pipeline) run test_pipeline.sh ;;
  versions) run versions.sh ;;
  all)      run versions.sh; run test_kafka.sh; run test_flume.sh; run test_sqoop.sh; run test_pipeline.sh ;;
  *) echo "usage: $0 [all|versions|kafka|flume|sqoop|pipeline]"; exit 2 ;;
esac
echo; echo "Rapport : $DIR/results/$(date +%F).log"
exit $status
