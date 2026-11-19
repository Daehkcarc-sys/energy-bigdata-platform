# Shared helpers for the tool tests (sourced). Every result is also appended to
# tests/results/<date>.log so the evidence persists after the demo.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT/infra/vm/env.sh"
source "$ROOT/infra/vm/lib.sh"
RESULTS_DIR="$ROOT/tests/results"
mkdir -p "$RESULTS_DIR"
RESULT_LOG="$RESULTS_DIR/$(date +%F).log"
PASSED=0; FAILED=0
TEST_ID="t$(date +%H%M%S)"

log()  { echo "$*" | tee -a "$RESULT_LOG"; }
step() { log ""; log "--- $*"; }
pass() { PASSED=$((PASSED + 1)); log "  [PASS] $*"; }
fail() { FAILED=$((FAILED + 1)); log "  [FAIL] $*"; }
check_eq() {  # label expected actual
  if [ "$2" = "$3" ]; then pass "$1 (attendu $2, obtenu $3)"; else fail "$1 (attendu $2, obtenu $3)"; fi
}
header() { log ""; log "================ $* — $(date '+%F %T')"; }
summary() {
  log "RÉSULTAT $1 : $PASSED réussi(s), $FAILED échec(s)"
  [ "$FAILED" -eq 0 ]
}
