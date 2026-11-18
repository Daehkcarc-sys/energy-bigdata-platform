#!/usr/bin/env python3
"""Flux 1 — archive the topic `meter_readings` into the HDFS raw zone.

Every message becomes one JSON line in <base>/datalake/raw/meter_readings/dt=YYYY-MM-DD/
(dt = Kafka ingestion date). The line keeps every message field plus its Kafka
coordinates (partition, offset, timestamp) so the batch job can deduplicate;
an unreadable message is kept as-is in `raw_value` (the raw zone loses nothing).

The checkpoint directory makes restarts resume exactly where the job stopped,
and the file sink's _spark_metadata log gives exactly-once output.

  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4 \
      --py-files spark/energy_schemas.py spark/raw_archiver.py
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from energy_schemas import parse_readings, read_kafka


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="meter_readings")
    p.add_argument("--base", default="hdfs://localhost:9000", help="filesystem root (hdfs://... or file:///...)")
    p.add_argument("--trigger", default="30 seconds")
    p.add_argument("--starting-offsets", default="earliest")
    a = p.parse_args()

    output = a.base + "/datalake/raw/meter_readings"
    checkpoint = a.base + "/checkpoints/meter_readings_raw"

    spark = (SparkSession.builder.appName("energy-raw-archiver")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    readings = parse_readings(read_kafka(spark, a.bootstrap, a.topic, a.starting_offsets, "raw_archiver"))
    raw = (readings
           # keep raw_value only when the JSON could not be parsed (nulls are not written)
           .withColumn("raw_value", F.when(F.col("meter_id").isNull(), F.col("raw_value")))
           .withColumn("kafka_ts", F.date_format("kafka_ts", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
           .withColumn("dt", F.substring("kafka_ts", 1, 10)))

    query = (raw.writeStream
             .queryName("meter_readings_raw")
             .format("json")
             .option("path", output)
             .option("checkpointLocation", checkpoint)
             .partitionBy("dt")
             .outputMode("append")
             .trigger(processingTime=a.trigger)
             .start())
    print("raw archiver started: %s -> %s (checkpoint %s)" % (a.topic, output, checkpoint))
    query.awaitTermination()


if __name__ == "__main__":
    main()
