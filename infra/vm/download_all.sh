#!/usr/bin/env bash
# Download every archive the platform needs into a cache folder (default ~/bigdata-downloads).
# The install scripts look in this folder first, so the archives can be downloaded once
# (on the host, a fast connection...) and copied to the VM through a shared folder.
#   bash infra/vm/download_all.sh [cache_dir]
set -uo pipefail
CACHE="${1:-${BIGDATA_DOWNLOADS:-$HOME/bigdata-downloads}}"
mkdir -p "$CACHE"

MIRRORS=(https://dlcdn.apache.org https://mirrors.ocf.berkeley.edu/apache https://downloads.apache.org https://archive.apache.org/dist)
MAVEN=https://repo1.maven.org/maven2

# file|path under the Apache dist tree
APACHE_FILES=(
  "hadoop-3.3.6.tar.gz|hadoop/common/hadoop-3.3.6"
  "kafka_2.13-4.2.2.tgz|kafka/4.2.2"
  "spark-4.1.4-bin-hadoop3.tgz|spark/spark-4.1.4"
  "apache-flume-1.11.0-bin.tar.gz|flume/1.11.0"
  "sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz|sqoop/1.4.7"
  "apache-hive-4.0.1-bin.tar.gz|hive/hive-4.0.1"
  "apache-tez-0.10.4-bin.tar.gz|tez/0.10.4"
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

fetch() {  # dest url...
  local dest=$1; shift
  for url in "$@"; do
    echo "  -> $url"
    # keep $dest.part on failure: the next attempt (or the next run) resumes it with -C -
    if curl -fL --retry 5 --retry-delay 5 --connect-timeout 20 -C - -o "$dest.part" "$url"; then
      mv "$dest.part" "$dest"; return 0
    fi
  done
  return 1
}

status=0
for entry in "${APACHE_FILES[@]}"; do
  f=${entry%%|*}; p=${entry#*|}
  if [ -f "$CACHE/$f" ] && ok "$CACHE/$f"; then echo "OK  $f (cached)"; continue; fi
  echo "GET $f"
  urls=(); for m in "${MIRRORS[@]}"; do urls+=("$m/$p/$f"); done
  fetch "$CACHE/$f" "${urls[@]}" && ok "$CACHE/$f" && echo "OK  $f" || { echo "FAIL $f"; status=1; }
done
for entry in "${MAVEN_FILES[@]}"; do
  f=${entry%%|*}; p=${entry#*|}
  if [ -f "$CACHE/$f" ]; then echo "OK  $f (cached)"; continue; fi
  echo "GET $f"
  fetch "$CACHE/$f" "$MAVEN/$p/$f" && echo "OK  $f" || { echo "FAIL $f"; status=1; }
done
ls -la "$CACHE"
exit $status
