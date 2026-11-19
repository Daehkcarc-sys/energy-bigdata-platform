# Environment of the reference VM — sourced from ~/.bashrc by 00_prerequisites.sh.
# Java 8 is the default (Hadoop, Hive, Flume, Sqoop); Kafka and Spark set Java 17 themselves.
export BIGDATA_HOME=/opt/bigdata
export BIGDATA_DATA=/opt/bigdata/data
export BIGDATA_DOWNLOADS=${BIGDATA_DOWNLOADS:-$HOME/bigdata-downloads}
export BIGDATA_LOGS=$BIGDATA_DATA/logs

export JAVA8_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export JAVA17_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export JAVA_HOME=$JAVA8_HOME

export HADOOP_VERSION=3.3.6
export KAFKA_VERSION=4.2.2
export SPARK_VERSION=4.1.4
export FLUME_VERSION=1.11.0
export SQOOP_VERSION=1.4.7
export HIVE_VERSION=4.0.1
export TEZ_VERSION=0.10.4
export AIRFLOW_VERSION=3.3.2
export SUPERSET_VERSION=6.1.0

export HADOOP_HOME=$BIGDATA_HOME/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export HADOOP_COMMON_HOME=$HADOOP_HOME
export HADOOP_HDFS_HOME=$HADOOP_HOME
export HADOOP_YARN_HOME=$HADOOP_HOME
export HADOOP_MAPRED_HOME=$HADOOP_HOME
export KAFKA_HOME=$BIGDATA_HOME/kafka
export SPARK_HOME=$BIGDATA_HOME/spark
export FLUME_HOME=$BIGDATA_HOME/flume
export SQOOP_HOME=$BIGDATA_HOME/sqoop
export HIVE_HOME=$BIGDATA_HOME/hive
export HIVE_CONF_DIR=$HIVE_HOME/conf
export TEZ_HOME=$BIGDATA_HOME/tez
export TEZ_CONF_DIR=$TEZ_HOME/conf
export PROJECT_VENV=$BIGDATA_HOME/venv
export AIRFLOW_VENV=$BIGDATA_HOME/airflow-venv
export SUPERSET_VENV=$BIGDATA_HOME/superset-venv
export AIRFLOW_HOME=$BIGDATA_DATA/airflow
export SUPERSET_HOME=$BIGDATA_DATA/superset
export SUPERSET_CONFIG_PATH=$SUPERSET_HOME/superset_config.py

# MySQL (energy_db: Sqoop source and target, also hosts the Hive metastore)
export MYSQL_DB=energy_db
export MYSQL_ETL_USER=etl
export MYSQL_ETL_PASSWORD=${MYSQL_ETL_PASSWORD:-Etl#2026energy}

# Spark Kafka connector, used by every spark-submit of the streaming jobs
export SPARK_KAFKA_PKG=org.apache.spark:spark-sql-kafka-0-10_2.13:$SPARK_VERSION

export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$KAFKA_HOME/bin:$SPARK_HOME/bin:$FLUME_HOME/bin:$SQOOP_HOME/bin:$HIVE_HOME/bin:$PATH
