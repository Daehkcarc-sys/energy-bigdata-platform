#!/usr/bin/env bash
# Install the whole platform in order (00 -> 10), one log per step in /opt/bigdata/data/logs/install.
#   bash infra/vm/install_all.sh            all steps
#   bash infra/vm/install_all.sh 6          resume from step 06
# SKIP_DOWNLOAD=1: wait for the archives instead of downloading them (shared download folder).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
FROM=${1:-0}
LOGDIR=/opt/bigdata/data/logs/install
sudo mkdir -p "$LOGDIR" && sudo chown -R "$USER":"$USER" /opt/bigdata

for script in "$HERE"/0[0-9]_*.sh "$HERE"/10_*.sh; do
  n=$(basename "$script" | cut -c1-2)
  [ "$((10#$n))" -lt "$FROM" ] && continue
  echo "=== $(date +%T) $(basename "$script")"
  # each step in a fresh login-like shell so that ~/.bashrc changes (env.sh) apply
  if ! bash -lc "source $HERE/env.sh; bash $script" > "$LOGDIR/$(basename "$script" .sh).log" 2>&1; then
    echo "!!! $(basename "$script") failed — see $LOGDIR/$(basename "$script" .sh).log (tail below)"
    tail -25 "$LOGDIR/$(basename "$script" .sh).log"
    echo "resume with: bash infra/vm/install_all.sh $((10#$n))"
    exit 1
  fi
  tail -1 "$LOGDIR/$(basename "$script" .sh).log"
done
echo "=== $(date +%T) platform installed"
bash "$HERE/../../platform.sh" status
