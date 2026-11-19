#!/usr/bin/env python3
"""Flux 4 — real-time energy indicators and alerts (Spark Structured Streaming).

Reads `meter_readings` independently of Flux 1 (own offsets, kept in its checkpoint) and
runs three streaming queries:

  1. energy_kpi_5min : 5-minute windows on event_ts — total kWh, average kWh per
     household, estimated power, active meters / households
     -> Parquet <base>/datalake/analytics/realtime/energy_kpi_5min
  2. meter_kpi_5min  : same windows per meter
     -> Parquet <base>/datalake/analytics/realtime/meter_kpi_5min
  3. alerts          : stateful rules per meter (cahier des charges §11.5)
       (a) THRESHOLD_EXCEEDED  kWh > tariff threshold (tariffs table) or global threshold
       (b) SUDDEN_SPIKE        kWh > spike_factor x exponential moving average of the meter
       (c) NO_DATA             no reading from a meter for --no-data-seconds
     -> Kafka topic energy_alerts + Parquet <base>/datalake/analytics/realtime/energy_alerts

  spark-submit --master local[2] \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4 \
      --py-files spark/energy_schemas.py spark/realtime_kpis.py --console
"""
import argparse
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import (BooleanType, DoubleType, LongType, StringType,
                               StructField, StructType)

from energy_schemas import ALERT_SCHEMA, parse_readings, read_kafka

STATE_SCHEMA = StructType([
    StructField("ema_kwh", DoubleType()),
    StructField("n", LongType()),
    StructField("household_id", StringType()),
    StructField("last_event_ms", LongType()),
    StructField("no_data_alerted", BooleanType()),
])
ISO_MS = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"


def load_thresholds(spark, path):
    """tariff_type -> max_kwh_per_interval. Accepts the seed CSV (with header) or the
    Sqoop import of `tariffs` (no header, columns in table order: tariff_type, label,
    price_eur_per_kwh, max_kwh_per_interval, updated_at)."""
    if not path:
        return {}
    rows = spark.read.csv(path, header=False).collect()
    out = {}
    for r in rows:
        if r[0] is None or r[0].strip() == "tariff_type":
            continue
        try:
            out[r[0].strip()] = float(r[3])
        except (TypeError, ValueError, IndexError):
            pass
    return out


def make_alert_fn(global_threshold, tariff_thresholds, spike_factor, spike_min_delta,
                  min_history, ema_alpha, no_data_ms):
    """Build the per-meter state function used by applyInPandasWithState."""

    def alert(alert_type, severity, meter_id, household_id, event_ts, kwh, ref, threshold, message):
        ts_txt = event_ts.isoformat() if event_ts is not None else "none"
        return {
            "alert_id": "%s|%s|%s" % (meter_id, alert_type, ts_txt),
            "alert_type": alert_type, "severity": severity,
            "meter_id": meter_id, "household_id": household_id,
            "event_ts": event_ts,
            "detected_at": pd.Timestamp(datetime.now(timezone.utc)).tz_localize(None),
            "consumption_kwh": kwh, "reference_kwh": ref, "threshold_kwh": threshold,
            "message": message,
        }

    def fn(key, pdfs, state):
        meter_id = key[0]
        alerts = []

        if state.hasTimedOut:
            # (c) nothing received from this meter for no_data_ms
            ema, n, household_id, last_ms, alerted = state.get
            if not alerted:
                last = pd.Timestamp(last_ms, unit="ms")
                alerts.append(alert("NO_DATA", "WARNING", meter_id, household_id, last, None, None, None,
                                    "Aucune mesure depuis %d s (dernière : %s UTC)"
                                    % (no_data_ms // 1000, last.strftime("%H:%M:%S"))))
            state.update((ema, n, household_id, last_ms, True))
            # no new timeout: the meter stays silent until a new reading arrives
        else:
            if state.exists:
                ema, n, household_id, last_ms, _ = state.get
            else:
                ema, n, household_id, last_ms = None, 0, None, 0
            for pdf in pdfs:
                for row in pdf.sort_values("event_ts").itertuples(index=False):
                    kwh = float(row.consumption_kwh)
                    household_id = row.household_id
                    threshold = tariff_thresholds.get(row.tariff_type, global_threshold)
                    # (a) tariff / global threshold
                    if kwh > threshold:
                        alerts.append(alert("THRESHOLD_EXCEEDED", "CRITICAL", meter_id, household_id,
                                            row.event_ts, kwh, threshold, threshold,
                                            "Consommation %.3f kWh au-dessus du seuil %.3f kWh (tarif %s)"
                                            % (kwh, threshold, row.tariff_type)))
                    # (b) sudden rise compared with the recent moving average
                    if (ema is not None and n >= min_history
                            and kwh > spike_factor * ema and kwh - ema > spike_min_delta):
                        alerts.append(alert("SUDDEN_SPIKE", "WARNING", meter_id, household_id,
                                            row.event_ts, kwh, ema, threshold,
                                            "Hausse brutale : %.3f kWh contre une moyenne mobile de %.3f kWh"
                                            % (kwh, ema)))
                    ema = kwh if ema is None else ema_alpha * kwh + (1 - ema_alpha) * ema
                    n += 1
                    last_ms = max(last_ms, int(pd.Timestamp(row.event_ts).value // 1_000_000))
            state.update((ema, n, household_id, last_ms, False))
            state.setTimeoutDuration(no_data_ms)

        if alerts:
            yield pd.DataFrame(alerts, columns=[f.name for f in ALERT_SCHEMA.fields])

    return fn


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="meter_readings")
    p.add_argument("--alerts-topic", default="energy_alerts")
    p.add_argument("--base", default="hdfs://localhost:9000", help="filesystem root (hdfs://... or file:///...)")
    p.add_argument("--starting-offsets", default="latest")
    p.add_argument("--trigger", default="30 seconds")
    p.add_argument("--window", default="5 minutes")
    p.add_argument("--watermark", default="1 minute")
    p.add_argument("--tariffs-path", help="tariffs CSV (seed file or Sqoop import dir) for per-tariff thresholds")
    p.add_argument("--threshold-kwh", type=float, default=3.0, help="global threshold per 30-min reading (fallback when no tariff threshold)")
    p.add_argument("--spike-factor", type=float, default=4.0)
    p.add_argument("--spike-min-delta", type=float, default=1.5, help="minimal kWh above the average (tuned on real data: ~0.2 alert per slot for 200 meters)")
    p.add_argument("--min-history", type=int, default=4, help="readings needed before spike detection")
    p.add_argument("--ema-alpha", type=float, default=0.3)
    p.add_argument("--no-data-seconds", type=int, default=120)
    p.add_argument("--console", action="store_true", help="also print live 5-min KPIs (update mode)")
    a = p.parse_args()

    analytics = a.base + "/datalake/analytics/realtime"
    checkpoints = a.base + "/checkpoints/realtime"

    spark = (SparkSession.builder.appName("energy-realtime-kpis")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    thresholds = load_thresholds(spark, a.tariffs_path)
    print("thresholds per tariff: %s (global default %.2f kWh)" % (thresholds or "none", a.threshold_kwh))

    readings = (parse_readings(read_kafka(spark, a.bootstrap, a.topic, a.starting_offsets, "realtime_kpis"))
                .where(F.col("meter_id").isNotNull()
                       & F.col("consumption_kwh").isNotNull()
                       & (F.col("consumption_kwh") >= 0))
                .withColumn("event_ts", F.to_timestamp("event_ts"))
                .withColumn("interval_minutes", F.coalesce("interval_minutes", F.lit(30)))
                .withColumn("power_kw", F.col("consumption_kwh") * 60 / F.col("interval_minutes"))
                .withWatermark("event_ts", a.watermark))

    win = F.window("event_ts", a.window)

    # 1. global indicators per 5-minute window
    global_kpi = (readings.groupBy(win)
                  .agg(F.round(F.sum("consumption_kwh"), 4).alias("total_kwh"),
                       F.count("*").alias("readings"),
                       F.approx_count_distinct("meter_id", 0.01).alias("active_meters"),
                       F.approx_count_distinct("household_id", 0.01).alias("active_households"),
                       F.avg("consumption_kwh").alias("avg_kwh_per_reading"),
                       F.avg("power_kw").alias("avg_power_kw"))
                  .select(F.col("window.start").alias("window_start"),
                          F.col("window.end").alias("window_end"),
                          "total_kwh", "readings", "active_meters", "active_households",
                          F.round(F.col("total_kwh") / F.col("active_households"), 4).alias("avg_kwh_per_household"),
                          F.round("avg_kwh_per_reading", 4).alias("avg_kwh_per_reading"),
                          # mean power of one meter x number of meters = estimated load of the network
                          F.round(F.col("avg_power_kw") * F.col("active_meters"), 3).alias("est_total_power_kw"))
                  .withColumn("dt", F.date_format("window_start", "yyyy-MM-dd")))

    q_global = (global_kpi.writeStream.queryName("energy_kpi_5min")
                .format("parquet").outputMode("append")
                .option("path", analytics + "/energy_kpi_5min")
                .option("checkpointLocation", checkpoints + "/energy_kpi_5min")
                .partitionBy("dt").trigger(processingTime=a.trigger).start())

    # 2. per-meter indicators per 5-minute window
    meter_kpi = (readings.groupBy(win, "meter_id", "household_id", "tariff_type")
                 .agg(F.round(F.sum("consumption_kwh"), 4).alias("total_kwh"),
                      F.count("*").alias("readings"),
                      F.max("consumption_kwh").alias("max_kwh"))
                 .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                         "meter_id", "household_id", "tariff_type", "total_kwh", "readings", "max_kwh")
                 .withColumn("dt", F.date_format("window_start", "yyyy-MM-dd")))

    q_meter = (meter_kpi.writeStream.queryName("meter_kpi_5min")
               .format("parquet").outputMode("append")
               .option("path", analytics + "/meter_kpi_5min")
               .option("checkpointLocation", checkpoints + "/meter_kpi_5min")
               .partitionBy("dt").trigger(processingTime=a.trigger).start())

    # 3. alerts (stateful per meter)
    alert_fn = make_alert_fn(a.threshold_kwh, thresholds, a.spike_factor, a.spike_min_delta,
                             a.min_history, a.ema_alpha, a.no_data_seconds * 1000)
    alerts = (readings.select("meter_id", "household_id", "tariff_type", "event_ts", "consumption_kwh")
              .groupBy("meter_id")
              .applyInPandasWithState(alert_fn, ALERT_SCHEMA, STATE_SCHEMA, "append",
                                      GroupStateTimeout.ProcessingTimeTimeout))

    def publish_alerts(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        batch_df.persist()
        (batch_df.select(F.col("meter_id").alias("key"),
                         F.to_json(F.struct(*batch_df.columns), {"timestampFormat": ISO_MS}).alias("value"))
         .write.format("kafka")
         .option("kafka.bootstrap.servers", a.bootstrap)
         .option("topic", a.alerts_topic).save())
        (batch_df.withColumn("dt", F.date_format("detected_at", "yyyy-MM-dd"))
         .write.mode("append").partitionBy("dt").parquet(analytics + "/energy_alerts"))
        for r in batch_df.groupBy("alert_type").count().collect():
            print("[batch %d] %d x %s" % (batch_id, r["count"], r["alert_type"]))
        batch_df.unpersist()

    q_alerts = (alerts.writeStream.queryName("energy_alerts")
                .foreachBatch(publish_alerts)
                .option("checkpointLocation", checkpoints + "/energy_alerts")
                .trigger(processingTime=a.trigger).start())

    if a.console:
        (global_kpi.drop("dt").writeStream.queryName("console_kpi")
         .format("console").outputMode("update").option("truncate", "false")
         .trigger(processingTime=a.trigger).start())

    print("realtime KPIs started: %s -> %s, alerts -> topic %s"
          % (a.topic, analytics, a.alerts_topic))
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
