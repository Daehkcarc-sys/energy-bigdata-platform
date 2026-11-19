#!/usr/bin/env bash
# Reference VM — step 6: Flume 1.11.0 (Java 8), HDFS sink using the local Hadoop jars.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/env.sh"
source "$HERE/lib.sh"

install_archive "apache-flume-$FLUME_VERSION-bin.tar.gz" "apache-flume-$FLUME_VERSION-bin" "$FLUME_HOME"

cat > "$FLUME_HOME/conf/flume-env.sh" <<EOF
export JAVA_HOME=$JAVA8_HOME
export JAVA_OPTS="-Xms256m -Xmx512m"
EOF

# Known conflict with Hadoop 3: Flume ships Guava 11, the HDFS client needs Guava 27
# (symptom: NoSuchMethodError com.google.common.base.Preconditions.checkArgument)
mkdir -p "$FLUME_HOME/lib-removed"
for jar in "$FLUME_HOME"/lib/guava-*.jar; do
  [ -e "$jar" ] && mv "$jar" "$FLUME_HOME/lib-removed/" && echo "removed $(basename "$jar")"
done

# directories used by energy_logs.conf
sudo mkdir -p /var/log/energy-gateway
sudo chown "$USER":"$USER" /var/log/energy-gateway
mkdir -p "$BIGDATA_DATA"/flume/{checkpoint,data}
hdfs dfs -mkdir -p /datalake/raw/meter_logs

"$FLUME_HOME/bin/flume-ng" version | head -1
echo "OK — start the agent with flume/flume_ctl.sh start. Next: 07_sqoop.sh"
