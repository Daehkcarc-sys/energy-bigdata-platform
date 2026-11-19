#!/usr/bin/env python3
"""Daily batch (cahier des charges §11.6) — raw zone -> curated + analytics zones.

Inputs (raw zone)
  /datalake/raw/meter_readings     JSON, Flux 1 (Kafka, written by raw_archiver.py)
  /datalake/raw/meter_logs         JSON lines, Flux 2 (Flume)
  /datalake/raw/{households,meters,regions,tariffs}   CSV, Flux 3 (Sqoop import, no header)

Steps
  1. clean readings: valid JSON, non-null, 0 <= kWh <= 50, valid timestamps,
     deduplicated on reading_id (keeps the first Kafka offset)
  2. analyse gateway logs: received / invalid / errors / disconnections / alerts per meter and day
  3. join readings x meters x households x regions x tariffs
  4. indicators: hourly and daily consumption (household, region), comparison with the
     household's reference profile and the tariff threshold, peaks and anomalies,
     availability rate = readings received / readings expected (48 per meter and day)

Outputs (overwritten at every run: the job is idempotent)
  /datalake/curated/meter_readings          Parquet, partition day
  /datalake/curated/gateway_events          Parquet, partition day
  /datalake/analytics/consumption_hourly    Parquet
  /datalake/analytics/consumption_daily_household  Parquet, partition day
  /datalake/analytics/consumption_daily_region     Parquet
  /datalake/analytics/anomalies             Parquet
  /datalake/analytics/gateway_daily         Parquet, partition day
  /datalake/analytics/energy_kpi_daily      Parquet  + energy_kpi_daily_csv (Sqoop export)

  spark-submit spark/batch/daily_batch.py [--base hdfs://localhost:9000] [--reference-from-seeds data/seeds]
"""
import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType)

READINGS_PER_DAY = 48          # one reading every 30 minutes
MAX_PLAUSIBLE_KWH = 50.0       # per half hour: above that, a sensor error
ANOMALY_ZSCORE = 4.0

READING_SCHEMA = StructType([
    StructField("reading_id", StringType()), StructField("meter_id", StringType()),
    StructField("household_id", StringType()), StructField("tariff_type", StringType()),
    StructField("original_ts", StringType()), StructField("event_ts", StringType()),
    StructField("consumption_kwh", DoubleType()), StructField("interval_minutes", IntegerType()),
    StructField("source", StringType()), StructField("raw_value", StringType()),
    StructField("kafka_partition", IntegerType()), StructField("kafka_offset", LongType()),
    StructField("kafka_ts", StringType()),
])
LOG_SCHEMA = StructType([
    StructField("event_type", StringType()), StructField("log_level", StringType()),
    StructField("event_ts", StringType()), StructField("household_id", StringType()),
    StructField("meter_id", StringType()), StructField("status", StringType()),
    StructField("reading_id", StringType()), StructField("original_ts", StringType()),
    StructField("tariff_type", StringType()), StructField("consumption_kwh", DoubleType()),
    StructField("error_code", StringType()), StructField("reason", StringType()),
])
# Sqoop text files: columns in MySQL table order (mysql/schema.sql)
REF_COLUMNS = {
    "regions": ["region_id", "region_name", "updated_at"],
    "tariffs": ["tariff_type", "label", "price_eur_per_kwh", "max_kwh_per_interval", "updated_at"],
    "households": ["household_id", "region_id", "tariff_type", "acorn", "acorn_grouped", "updated_at"],
    "meters": ["meter_num", "meter_id", "household_id", "status", "updated_at"],
}
KPI_EXPORT_COLUMNS = ["day", "region_id", "region_name", "households", "total_kwh",
                      "avg_kwh_per_household", "peak_kwh", "readings_received", "readings_expected",
                      "availability_rate", "invalid_readings", "gateway_errors", "disconnections",
                      "threshold_alerts", "computed_at"]


def read_reference(spark, base, seeds_dir, table):
    if seeds_dir:   # dev / before the first Sqoop import: CSV with header
        return spark.read.csv(f"{seeds_dir}/{table}.csv", header=True)
    df = spark.read.csv(f"{base}/datalake/raw/{table}", header=False, nullValue="\\N")
    return df.toDF(*REF_COLUMNS[table][:len(df.columns)])


def path_exists(spark, path):
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs.exists(hpath)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="hdfs://localhost:9000")
    p.add_argument("--reference-from-seeds", help="read reference CSVs with header from this folder")
    a = p.parse_args()
    raw, curated, analytics = (f"{a.base}/datalake/{z}" for z in ("raw", "curated", "analytics"))

    spark = (SparkSession.builder.appName("energy-daily-batch")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.sources.partitionOverwriteMode", "static")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    computed_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    # ---------------------------------------------------------------- reference (Sqoop)
    regions = read_reference(spark, a.base, a.reference_from_seeds, "regions") \
        .select(F.col("region_id").cast("int"), "region_name")
    tariffs = read_reference(spark, a.base, a.reference_from_seeds, "tariffs") \
        .select("tariff_type", F.col("price_eur_per_kwh").cast("double"),
                F.col("max_kwh_per_interval").cast("double").alias("threshold_kwh"))
    households = read_reference(spark, a.base, a.reference_from_seeds, "households") \
        .select("household_id", F.col("region_id").cast("int"),
                F.col("tariff_type").alias("contract_tariff"), "acorn_grouped")
    meters = read_reference(spark, a.base, a.reference_from_seeds, "meters") \
        .select("meter_id", "household_id", F.col("status").alias("meter_status"))
    ref = (meters.join(households, "household_id", "left")
           .join(regions, "region_id", "left")
           .join(tariffs, households.contract_tariff == tariffs.tariff_type, "left")
           .drop("tariff_type")
           .withColumnRenamed("contract_tariff", "tariff_type")
           .cache())

    # ---------------------------------------------------------------- 1. clean readings
    raw_readings = spark.read.schema(READING_SCHEMA).json(f"{raw}/meter_readings")
    total_raw = raw_readings.count()
    w_dup = Window.partitionBy("reading_id").orderBy(F.col("kafka_offset").cast("long"))
    readings = (raw_readings
                .where(F.col("raw_value").isNull() & F.col("reading_id").isNotNull())
                .withColumn("reading_ts", F.to_timestamp("original_ts"))
                .where(F.col("reading_ts").isNotNull()
                       & F.col("consumption_kwh").isNotNull()
                       & F.col("consumption_kwh").between(0, MAX_PLAUSIBLE_KWH))
                .withColumn("rn", F.row_number().over(w_dup)).where("rn = 1").drop("rn")
                .select("reading_id", "meter_id", "reading_ts", "consumption_kwh",
                        F.col("event_ts").alias("emitted_at"), "source")
                .join(ref.drop("meter_status"), "meter_id", "left")
                .withColumn("day", F.to_date("reading_ts"))
                .withColumn("hour", F.hour("reading_ts"))
                .withColumn("over_threshold", F.col("consumption_kwh") > F.col("threshold_kwh"))
                .cache())
    kept = readings.count()
    (readings.write.mode("overwrite").partitionBy("day").parquet(f"{curated}/meter_readings"))
    print(f"[1] readings: {total_raw} raw -> {kept} valid and unique ({total_raw - kept} rejected)")

    # ---------------------------------------------------------------- 2. gateway logs (Flume)
    logs_path = f"{raw}/meter_logs"
    if path_exists(spark, logs_path):
        events = (spark.read.schema(LOG_SCHEMA).json(logs_path)
                  .where(F.col("event_type").isNotNull())
                  .withColumn("day", F.coalesce(F.to_date(F.to_timestamp("original_ts")),
                                                F.to_date(F.to_timestamp("event_ts"))))
                  .cache())
    else:
        print("[2] no Flume logs yet: gateway indicators will be empty")
        events = spark.createDataFrame([], StructType(LOG_SCHEMA.fields).add("day", "date"))
    events.write.mode("overwrite").partitionBy("day").parquet(f"{curated}/gateway_events")

    def count_type(name, *types):
        return F.sum(F.when(F.col("event_type").isin(*types), 1).otherwise(0)).alias(name)

    gateway_daily = (events.where(F.col("meter_id").isNotNull() & F.col("day").isNotNull())
                     .groupBy("day", "meter_id")
                     .agg(count_type("log_received", "measurement_received"),
                          count_type("invalid_readings", "invalid_measurement"),
                          count_type("gateway_errors", "gateway_error"),
                          count_type("disconnections", "connection_lost"),
                          count_type("log_alerts", "consumption_alert"))
                     .join(ref.select("meter_id", "household_id", "region_id"), "meter_id", "left")
                     .withColumn("expected", F.lit(READINGS_PER_DAY))
                     .withColumn("log_availability_rate",
                                 F.round(F.try_divide("log_received", "expected"), 4)))
    gateway_daily.write.mode("overwrite").partitionBy("day").parquet(f"{analytics}/gateway_daily")
    print(f"[2] gateway events: {events.count()}")

    # ---------------------------------------------------------------- 3-4. indicators
    hourly = (readings.groupBy("day", "hour", "region_id", "region_name")
              .agg(F.round(F.sum("consumption_kwh"), 3).alias("total_kwh"),
                   F.countDistinct("household_id").alias("households"))
              .withColumn("avg_kwh_per_household", F.round(F.try_divide("total_kwh", "households"), 4)))
    hourly.write.mode("overwrite").parquet(f"{analytics}/consumption_hourly")

    w_peak = Window.partitionBy("day", "household_id").orderBy(F.desc("consumption_kwh"))
    peaks = (readings.withColumn("rn", F.row_number().over(w_peak)).where("rn = 1")
             .select("day", "household_id", F.col("reading_ts").alias("peak_ts")))
    daily_hh = (readings.groupBy("day", "household_id", "meter_id", "region_id", "region_name",
                                 "tariff_type", "acorn_grouped", "threshold_kwh", "price_eur_per_kwh")
                .agg(F.round(F.sum("consumption_kwh"), 3).alias("total_kwh"),
                     F.round(F.max("consumption_kwh"), 3).alias("peak_kwh"),
                     F.count("*").alias("readings"),
                     F.sum(F.col("over_threshold").cast("int")).alias("readings_over_threshold"))
                .join(peaks, ["day", "household_id"], "left"))
    # reference profile = the household's average daily consumption over the whole history
    w_hh = Window.partitionBy("household_id")
    daily_hh = (daily_hh
                .withColumn("reference_daily_kwh", F.round(F.avg("total_kwh").over(w_hh), 3))
                .withColumn("deviation_pct", F.round(
                    F.try_divide(F.col("total_kwh") - F.col("reference_daily_kwh"), F.col("reference_daily_kwh")) * 100, 1))
                .withColumn("cost_eur", F.round(F.col("total_kwh") * F.col("price_eur_per_kwh"), 2))
                .withColumn("completeness", F.round(F.try_divide(F.col("readings"), F.lit(READINGS_PER_DAY)), 4)))
    daily_hh.write.mode("overwrite").partitionBy("day").parquet(f"{analytics}/consumption_daily_household")

    daily_region = (daily_hh.groupBy("day", "region_id", "region_name")
                    .agg(F.countDistinct("household_id").alias("households"),
                         F.round(F.sum("total_kwh"), 3).alias("total_kwh"),
                         F.round(F.avg("total_kwh"), 3).alias("avg_kwh_per_household"),
                         F.max("peak_kwh").alias("peak_kwh"),
                         F.round(F.sum("cost_eur"), 2).alias("cost_eur"),
                         F.sum("readings").alias("readings_received"),
                         F.sum("readings_over_threshold").alias("threshold_alerts")))
    daily_region.write.mode("overwrite").parquet(f"{analytics}/consumption_daily_region")

    # anomalies: above the tariff threshold, or far above the household's usual level
    stats = readings.groupBy("household_id").agg(F.avg("consumption_kwh").alias("hh_avg_kwh"),
                                                 F.stddev("consumption_kwh").alias("hh_std_kwh"))
    anomalies = (readings.join(stats, "household_id")
                 .withColumn("zscore", F.round(F.try_divide(F.col("consumption_kwh") - F.col("hh_avg_kwh"),
                                                            F.col("hh_std_kwh")), 2))
                 .where(F.col("over_threshold") | (F.col("zscore") > ANOMALY_ZSCORE))
                 .withColumn("anomaly_type", F.when(F.col("over_threshold"), "THRESHOLD_EXCEEDED")
                             .otherwise("UNUSUAL_PEAK"))
                 .select("day", "reading_ts", "reading_id", "meter_id", "household_id", "region_id",
                         "region_name", "tariff_type", "consumption_kwh", "threshold_kwh",
                         F.round("hh_avg_kwh", 3).alias("hh_avg_kwh"), "zscore", "anomaly_type"))
    anomalies.write.mode("overwrite").parquet(f"{analytics}/anomalies")

    # ---------------------------------------------------------------- KPI per day x region
    meters_per_region = ref.where(F.col("meter_status") != "DECOMMISSIONED") \
        .groupBy("region_id").agg(F.count("*").alias("region_meters"))
    gw_region = (gateway_daily.groupBy("day", "region_id")
                 .agg(F.sum("invalid_readings").alias("invalid_readings"),
                      F.sum("gateway_errors").alias("gateway_errors"),
                      F.sum("disconnections").alias("disconnections")))
    kpi = (daily_region.join(meters_per_region, "region_id", "left")
           .join(gw_region, ["day", "region_id"], "left")
           .withColumn("readings_expected", F.col("region_meters") * READINGS_PER_DAY)
           .withColumn("availability_rate",
                       F.round(F.try_divide("readings_received", "readings_expected"), 4))
           .withColumn("computed_at", F.lit(computed_at))
           .select(*KPI_EXPORT_COLUMNS)
           .orderBy("day", "region_id"))
    kpi.write.mode("overwrite").parquet(f"{analytics}/energy_kpi_daily")
    # Sqoop 1.4.7 exports Parquet badly: CSV copy, no header, \N for nulls (§11.4)
    (kpi.withColumn("day", F.date_format("day", "yyyy-MM-dd"))
     .coalesce(1).write.mode("overwrite")
     .option("nullValue", "\\N").option("emptyValue", "")
     .csv(f"{analytics}/energy_kpi_daily_csv"))

    print(f"[3] days: {readings.select('day').distinct().count()}, households: "
          f"{readings.select('household_id').distinct().count()}, anomalies: {anomalies.count()}")
    kpi.show(12, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
