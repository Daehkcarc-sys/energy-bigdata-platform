"""Schemas shared by the streaming jobs (contract: docs/contrat_donnees_kafka.md)."""
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

READING_SCHEMA = StructType([
    StructField("reading_id", StringType()),
    StructField("meter_id", StringType()),
    StructField("household_id", StringType()),
    StructField("tariff_type", StringType()),
    StructField("original_ts", StringType()),
    StructField("event_ts", StringType()),
    StructField("consumption_kwh", DoubleType()),
    StructField("interval_minutes", IntegerType()),
    StructField("source", StringType()),
])

ALERT_SCHEMA = StructType([
    StructField("alert_id", StringType()),
    StructField("alert_type", StringType()),
    StructField("severity", StringType()),
    StructField("meter_id", StringType()),
    StructField("household_id", StringType()),
    StructField("event_ts", TimestampType()),
    StructField("detected_at", TimestampType()),
    StructField("consumption_kwh", DoubleType()),
    StructField("reference_kwh", DoubleType()),
    StructField("threshold_kwh", DoubleType()),
    StructField("message", StringType()),
])


def read_kafka(spark, bootstrap, topic, starting_offsets, group_prefix, max_offsets=None):
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap)
              .option("subscribe", topic)
              .option("startingOffsets", starting_offsets)
              .option("failOnDataLoss", "false")
              .option("groupIdPrefix", group_prefix))
    if max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets))
    return reader.load()


def parse_readings(kafka_df):
    """Kafka rows -> typed readings + Kafka metadata. Unparseable values give meter_id = null."""
    return (kafka_df
            .select(F.col("value").cast("string").alias("raw_value"),
                    F.col("partition").alias("kafka_partition"),
                    F.col("offset").alias("kafka_offset"),
                    F.col("timestamp").alias("kafka_ts"))
            .withColumn("r", F.from_json("raw_value", READING_SCHEMA))
            .select("r.*", "raw_value", "kafka_partition", "kafka_offset", "kafka_ts"))
