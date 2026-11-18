#!/usr/bin/env bash
# Reference VM — step 1: Hadoop 3.3.6 pseudo-distributed (HDFS + YARN), Java 8.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/env.sh"

if [ ! -d "$HADOOP_HOME" ]; then
  cd /tmp
  wget -nc "https://archive.apache.org/dist/hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz"
  tar -xzf "hadoop-$HADOOP_VERSION.tar.gz" -C "$BIGDATA_HOME"
  mv "$BIGDATA_HOME/hadoop-$HADOOP_VERSION" "$HADOOP_HOME"
fi

mkdir -p "$BIGDATA_DATA"/hadoop/{tmp,namenode,datanode}

# Config templates: __USER__ / __DATA__ placeholders
for f in core-site.xml hdfs-site.xml yarn-site.xml mapred-site.xml; do
  sed -e "s|__USER__|$USER|g" -e "s|__DATA__|$BIGDATA_DATA|g" \
      "$HERE/conf/hadoop/$f" > "$HADOOP_CONF_DIR/$f"
done

ENV_FILE="$HADOOP_CONF_DIR/hadoop-env.sh"
grep -q "# energy-project" "$ENV_FILE" || cat >> "$ENV_FILE" <<EOF
# energy-project
export JAVA_HOME=$JAVA8_HOME
export HADOOP_HEAPSIZE_MAX=1g
export HDFS_NAMENODE_OPTS="-Xmx1g"
export HDFS_DATANODE_OPTS="-Xmx512m"
export YARN_RESOURCEMANAGER_HEAPSIZE=512
export YARN_NODEMANAGER_HEAPSIZE=512
EOF

if [ ! -d "$BIGDATA_DATA/hadoop/namenode/current" ]; then
  hdfs namenode -format -nonInteractive
fi

start-dfs.sh
start-yarn.sh
sleep 5
hdfs dfsadmin -safemode wait
jps
echo "OK — HDFS UI http://localhost:9870 , YARN UI http://localhost:8088 ; next: 02_kafka.sh"
