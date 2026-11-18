# Environment of the reference VM — sourced from ~/.bashrc by 00_prerequisites.sh.
# Java 8 is the default (Hadoop, Hive, Flume, Sqoop); Kafka and Spark set Java 17 themselves.
export BIGDATA_HOME=/opt/bigdata
export BIGDATA_DATA=/opt/bigdata/data

export JAVA8_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export JAVA17_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export JAVA_HOME=$JAVA8_HOME

export HADOOP_VERSION=3.3.6
export KAFKA_VERSION=4.2.2
export SPARK_VERSION=4.1.4

export HADOOP_HOME=$BIGDATA_HOME/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export HADOOP_COMMON_HOME=$HADOOP_HOME
export HADOOP_MAPRED_HOME=$HADOOP_HOME
export KAFKA_HOME=$BIGDATA_HOME/kafka
export SPARK_HOME=$BIGDATA_HOME/spark
export PROJECT_VENV=$BIGDATA_HOME/venv

# Spark Kafka connector, used by every spark-submit of the streaming jobs
export SPARK_KAFKA_PKG=org.apache.spark:spark-sql-kafka-0-10_2.13:$SPARK_VERSION

export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$KAFKA_HOME/bin:$SPARK_HOME/bin:$PATH
