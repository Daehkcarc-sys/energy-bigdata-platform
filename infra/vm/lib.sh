# Helpers shared by the install scripts (sourced, not executed).

# install_archive <archive file> <dir name inside the archive> <target home>
# Extracts from $BIGDATA_DOWNLOADS (filled by download_all.sh) into <target home>.
install_archive() {
  local file=$1 inner=$2 target=$3
  if [ -d "$target" ]; then echo "already installed: $target"; return 0; fi
  if [ ! -f "$BIGDATA_DOWNLOADS/$file" ]; then
    if [ "${SKIP_DOWNLOAD:-0}" = 1 ]; then
      # the archives are being downloaded by someone else (e.g. the host, shared folder): wait
      echo "waiting for $BIGDATA_DOWNLOADS/$file ..."
      for _ in $(seq 1 1080); do [ -f "$BIGDATA_DOWNLOADS/$file" ] && break; sleep 10; done
    else
      bash "$(dirname "${BASH_SOURCE[0]}")/download_all.sh" "$BIGDATA_DOWNLOADS" || true
    fi
  fi
  [ -f "$BIGDATA_DOWNLOADS/$file" ] || { echo "missing $BIGDATA_DOWNLOADS/$file"; exit 1; }
  tar -xzf "$BIGDATA_DOWNLOADS/$file" -C "$BIGDATA_HOME"
  mv "$BIGDATA_HOME/$inner" "$target"
  echo "installed $target"
}

# wait_port <port> <name> [timeout s]
wait_port() {
  local port=$1 name=$2 timeout=${3:-120} t=0
  until (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null; do
    sleep 2; t=$((t + 2))
    if [ "$t" -ge "$timeout" ]; then echo "$name not listening on $port after ${timeout}s"; return 1; fi
  done
  echo "$name up on port $port"
}

# start_service <name> <command...>: start in background (no systemd needed), pid + log in $BIGDATA_LOGS
start_service() {
  local name=$1; shift
  mkdir -p "$BIGDATA_LOGS"
  if [ -f "$BIGDATA_LOGS/$name.pid" ] && kill -0 "$(cat "$BIGDATA_LOGS/$name.pid")" 2>/dev/null; then
    echo "$name already running (pid $(cat "$BIGDATA_LOGS/$name.pid"))"; return 0
  fi
  nohup "$@" > "$BIGDATA_LOGS/$name.log" 2>&1 &
  echo $! > "$BIGDATA_LOGS/$name.pid"
  echo "$name started (pid $!, log $BIGDATA_LOGS/$name.log)"
}

stop_service() {
  local name=$1
  if [ -f "$BIGDATA_LOGS/$name.pid" ]; then
    local pid; pid=$(cat "$BIGDATA_LOGS/$name.pid")
    pkill -TERM -P "$pid" 2>/dev/null; kill "$pid" 2>/dev/null && echo "$name stopped" || echo "$name was not running"
    rm -f "$BIGDATA_LOGS/$name.pid"
  fi
}

service_status() {
  local name=$1
  if [ -f "$BIGDATA_LOGS/$name.pid" ] && kill -0 "$(cat "$BIGDATA_LOGS/$name.pid")" 2>/dev/null; then
    echo "$name RUNNING"; else echo "$name STOPPED"; fi
}
