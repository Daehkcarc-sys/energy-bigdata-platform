#!/usr/bin/env bash
# Download every archive the platform needs into a cache folder (default ~/bigdata-downloads).
# The install scripts look in this folder first, so the archives can be downloaded once
# (on the host, a fast connection...) and copied to the VM through a shared folder.
#   bash infra/vm/download_all.sh [cache_dir]
set -uo pipefail
CACHE="${1:-${BIGDATA_DOWNLOADS:-$HOME/bigdata-downloads}}"
mkdir -p "$CACHE"

# one run at a time: two runs writing the same segments corrupt the archives
LOCK="$CACHE/.download.lock"
if [ -f "$LOCK" ] && kill -0 "$(cat "$LOCK")" 2>/dev/null; then
  echo "download_all is already running (pid $(cat "$LOCK"))"; exit 3
fi
echo $$ > "$LOCK"
trap 'rm -f "$LOCK"; kill $(jobs -p) 2>/dev/null' EXIT

MIRRORS=(https://dlcdn.apache.org https://mirrors.ocf.berkeley.edu/apache https://downloads.apache.org https://archive.apache.org/dist)
MAVEN=https://repo1.maven.org/maven2

# file|path under the Apache dist tree
APACHE_FILES=(
  "hadoop-3.3.6.tar.gz|hadoop/common/hadoop-3.3.6"
  "apache-flume-1.11.0-bin.tar.gz|flume/1.11.0"
  "sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz|sqoop/1.4.7"
  "apache-hive-4.0.1-bin.tar.gz|hive/hive-4.0.1"
  "apache-tez-0.10.4-bin.tar.gz|tez/0.10.4"
  "kafka_2.13-4.2.2.tgz|kafka/4.2.2"
  "spark-4.1.4-bin-hadoop3.tgz|spark/spark-4.1.4"
)
MAVEN_FILES=(
  "mysql-connector-j-8.4.0.jar|com/mysql/mysql-connector-j/8.4.0"
  "commons-lang-2.6.jar|commons-lang/commons-lang/2.6"
)

ok() {  # file is complete if gzip/jar integrity test passes
  case "$1" in
    *.jar) unzip -tq "$1" >/dev/null 2>&1 || python3 -c "import zipfile,sys; zipfile.ZipFile(sys.argv[1]).testzip()" "$1" 2>/dev/null ;;
    *)     gzip -t "$1" 2>/dev/null ;;
  esac
}

SEGMENTS=${SEGMENTS:-8}

remote_size() {  # Content-Length after redirects; empty if not 200, or if the mirror answers with an
                 # HTML page (the Apache CDN does that for retired projects such as Sqoop)
  curl -sIL --connect-timeout 20 "$1" | tr -d '\r' |
    awk 'tolower($1) ~ /^http/ {code=$2; html=0}
         tolower($1)=="content-length:" {len=$2}
         tolower($1)=="content-type:" && tolower($2) ~ /html/ {html=1}
         END {if (code==200 && !html) print len}'
}

fetch_segmented() {  # dest url : Apache throttles each connection, so download N byte ranges in parallel
  local dest=$1 url=$2 size seg k start end have head=0 pids=()
  size=$(remote_size "$url"); [ -n "$size" ] && [ "$size" -gt 20000000 ] || return 1
  [ "$(curl -sfL --connect-timeout 20 -r 0-9 "$url" | wc -c)" -eq 10 ] || return 1   # ranges supported?
  # bytes already downloaded by a single-stream attempt are kept as the head of the file
  if [ -f "$dest.part" ] && ! ls "$dest".seg* >/dev/null 2>&1; then mv "$dest.part" "$dest.head"; fi
  [ -f "$dest.head" ] && head=$(stat -c%s "$dest.head")
  [ "$head" -ge "$size" ] && { rm -f "$dest.head"; head=0; }
  seg=$(( (size - head + SEGMENTS - 1) / SEGMENTS ))
  for k in $(seq 0 $((SEGMENTS - 1))); do
    start=$((head + k * seg)); end=$((start + seg - 1)); [ "$end" -ge "$size" ] && end=$((size - 1))
    [ "$start" -ge "$size" ] && { : > "$dest.seg$k"; continue; }
    have=$(stat -c%s "$dest.seg$k" 2>/dev/null || echo 0)
    [ "$have" -gt $((end - start + 1)) ] && { rm -f "$dest.seg$k"; have=0; }
    if [ "$have" -lt $((end - start + 1)) ]; then
      ( for _ in $(seq 1 30); do
          have=$(stat -c%s "$dest.seg$k" 2>/dev/null || echo 0)
          [ "$have" -ge $((end - start + 1)) ] && break
          # abort a stalled connection (< 1 KB/s for 60 s) and resume it
          curl -sfL --connect-timeout 20 --speed-limit 1024 --speed-time 60                -r "$((start + have))-$end" "$url" >> "$dest.seg$k" || sleep 10
        done ) &
      pids+=($!)
    fi
  done
  [ ${#pids[@]} -gt 0 ] && wait "${pids[@]}"
  { [ -f "$dest.head" ] && cat "$dest.head"; for k in $(seq 0 $((SEGMENTS - 1))); do cat "$dest.seg$k"; done; } > "$dest.part"
  if [ "$(stat -c%s "$dest.part")" -eq "$size" ]; then
    if ok "$dest.part"; then mv "$dest.part" "$dest"; rm -f "$dest".seg* "$dest.head"; return 0; fi
    echo "  !! corrupt archive from $url, discarding it"; rm -f "$dest".seg* "$dest.head"
  fi
  rm -f "$dest.part"; return 1   # head + segments are kept: the next run resumes them
}

fetch() {  # dest url...
  local dest=$1; shift
  for url in "$@"; do
    if fetch_segmented "$dest" "$url"; then echo "  <- $url ($SEGMENTS segments)"; return 0; fi
    ls "$dest".seg* >/dev/null 2>&1 && return 1     # segments in progress: the next pass resumes them
    [ -n "$(remote_size "$url")" ] || continue      # not on this mirror
    echo "  -> $url"
    # keep $dest.part on failure: the next attempt (or the next run) resumes it with -C -
    if curl -fL --retry 5 --retry-delay 5 --connect-timeout 20 -C - -o "$dest.part" "$url"; then
      if ok "$dest.part"; then mv "$dest.part" "$dest"; return 0; fi
      echo "  !! invalid archive from $url, trying the next mirror"; rm -f "$dest.part"
    fi
  done
  return 1
}

status=0
for entry in "${MAVEN_FILES[@]}"; do
  f=${entry%%|*}; p=${entry#*|}
  if [ -f "$CACHE/$f" ]; then echo "OK  $f (cached)"; continue; fi
  echo "GET $f"
  fetch "$CACHE/$f" "$MAVEN/$p/$f" && echo "OK  $f" || { echo "FAIL $f"; status=1; }
done
for entry in "${APACHE_FILES[@]}"; do
  f=${entry%%|*}; p=${entry#*|}
  if [ -f "$CACHE/$f" ] && ok "$CACHE/$f"; then echo "OK  $f (cached)"; continue; fi
  echo "GET $f"
  urls=(); for m in "${MIRRORS[@]}"; do urls+=("$m/$p/$f"); done
  fetch "$CACHE/$f" "${urls[@]}" && ok "$CACHE/$f" && echo "OK  $f" || { echo "FAIL $f"; status=1; }
done
ls -la "$CACHE"
exit $status
