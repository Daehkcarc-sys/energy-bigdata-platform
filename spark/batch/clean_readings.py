"""
Étape 1 du batch quotidien : nettoyage des mesures  raw -> curated.

Lit   /datalake/raw/meter_readings/dt=AAAA-MM-JJ/   (JSON lines, écrit par raw_archiver.py)
Écrit /datalake/curated/meter_readings/reading_date=AAAA-MM-JJ/   (Parquet : mesures valides, dédoublonnées)
      /datalake/curated/rejected_readings/kafka_dt=AAAA-MM-JJ/    (Parquet : mesures rejetées + motif)

Usage :
    spark-submit spark/batch/clean_readings.py                  # tout le raw (idempotent)
    spark-submit spark/batch/clean_readings.py --dt 2026-11-18  # une seule partition raw (dt Kafka)
"""
import argparse
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

sys.path.insert(0, __file__.rsplit("/", 1)[0])
import config as cfg  # noqa: E402

# Schéma explicite = contrat de données §2 + champs ajoutés par raw_archiver (§4). Pas d'inférence.
RAW_SCHEMA = StructType([
    StructField("reading_id", StringType()),
    StructField("meter_id", StringType()),
    StructField("household_id", StringType()),
    StructField("tariff_type", StringType()),
    StructField("original_ts", StringType()),
    StructField("event_ts", StringType()),
    StructField("consumption_kwh", DoubleType()),
    StructField("interval_minutes", IntegerType()),
    StructField("source", StringType()),
    StructField("kafka_partition", IntegerType()),
    StructField("kafka_offset", LongType()),
    StructField("kafka_ts", StringType()),
    StructField("raw_value", StringType()),  # rempli seulement si le JSON était illisible
])


def build_spark():
    return (SparkSession.builder.appName("batch_clean_readings")
            # original_ts est une heure murale de Londres : on la lit telle quelle (pas de décalage ni de trou DST)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.sql.shuffle.partitions", "8")  # 200 par défaut : trop pour une VM mono-nœud
            .getOrCreate())


def read_raw(spark, dt=None):
    path = f"{cfg.RAW_READINGS}/dt={dt}" if dt else cfg.RAW_READINGS
    df = (spark.read.schema(RAW_SCHEMA)
          .option("mode", "PERMISSIVE")
          .option("basePath", cfg.RAW_READINGS)
          .json(path))
    # dt (partition Kafka) -> kafka_dt, pour ne pas le confondre avec la date métier reading_date
    return df.withColumn("kafka_dt", F.col("dt")).drop("dt") if "dt" in df.columns else df


def add_typed_columns(df):
    """try_cast : une valeur illisible donne NULL au lieu de faire échouer le job (Spark 4 = mode ANSI)."""
    return (df
            .withColumn("original_ts_t", F.col("original_ts").try_cast("timestamp"))
            .withColumn("event_ts_t", F.col("event_ts").try_cast("timestamp")))


def add_reject_reason(df):
    blank = lambda c: F.col(c).isNull() | (F.trim(F.col(c)) == "")
    is_london = F.col("source") == "london_smart_meter"
    ts_out_of_range = is_london & ~F.col("original_ts_t").between(
        F.lit(cfg.LONDON_TS_MIN).cast("timestamp"),
        F.lit(cfg.LONDON_TS_MAX + " 23:59:59").cast("timestamp"))

    reason = (F.when(F.col("raw_value").isNotNull(), "UNPARSABLE_JSON")
              .when(blank("meter_id"), "MISSING_METER_ID")
              .when(blank("household_id"), "MISSING_HOUSEHOLD_ID")
              .when(F.col("original_ts_t").isNull(), "BAD_ORIGINAL_TS")
              .when(ts_out_of_range, "ORIGINAL_TS_OUT_OF_RANGE")
              .when(F.col("interval_minutes").isNull() | (F.col("interval_minutes") <= 0), "BAD_INTERVAL")
              .when(F.col("consumption_kwh").isNull(), "NULL_CONSUMPTION")
              .when(F.col("consumption_kwh").isNaN(), "NAN_CONSUMPTION")
              .when(F.col("consumption_kwh") < 0, "NEGATIVE_CONSUMPTION")
              .when(F.col("consumption_kwh") > cfg.MAX_KWH_PER_INTERVAL, "OUTLIER_CONSUMPTION"))
    return df.withColumn("reject_reason", reason)


def deduplicate(valid):
    """Un même reading_id peut arriver plusieurs fois (rejeu Kafka) : on garde le dernier arrivé."""
    reading_id = F.coalesce(
        F.col("reading_id"),
        F.concat_ws("|", F.col("meter_id"), F.date_format("original_ts_t", "yyyy-MM-dd'T'HH:mm:ss")))
    w = Window.partitionBy("reading_id_k").orderBy(F.col("kafka_ts").desc_nulls_last(),
                                                   F.col("kafka_offset").desc_nulls_last())
    return (valid.withColumn("reading_id_k", reading_id)
            .withColumn("_rn", F.row_number().over(w))
            .filter("_rn = 1").drop("_rn"))


def to_curated(deduped):
    return deduped.select(
        F.col("reading_id_k").alias("reading_id"),
        "meter_id", "household_id", "tariff_type",
        F.col("original_ts_t").alias("original_ts"),
        F.col("event_ts_t").alias("event_ts"),
        "consumption_kwh", "interval_minutes", "source",
        F.try_divide(F.col("consumption_kwh") * 60, F.col("interval_minutes")).alias("power_kw"),
        F.to_date("original_ts_t").alias("reading_date"),  # date métier, basée sur original_ts
        "kafka_partition", "kafka_offset",
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dt", help="partition raw à traiter (dt Kafka, AAAA-MM-JJ) ; défaut : tout le raw")
    ap.add_argument("--raw", help="surcharge le chemin raw (tests)")
    ap.add_argument("--out", help="surcharge la racine de sortie (tests)")
    args = ap.parse_args()
    if args.raw:
        cfg.RAW_READINGS = args.raw
    if args.out:
        cfg.CURATED_READINGS = f"{args.out}/meter_readings"
        cfg.REJECTED_READINGS = f"{args.out}/rejected_readings"

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    df = add_reject_reason(add_typed_columns(read_raw(spark, args.dt))).cache()
    total = df.count()

    rejected = df.filter("reject_reason IS NOT NULL")
    valid = df.filter("reject_reason IS NULL")
    deduped = deduplicate(valid).cache()
    kept = deduped.count()
    n_rejected = rejected.count()

    (to_curated(deduped).write.mode("overwrite").partitionBy("reading_date").parquet(cfg.CURATED_READINGS))
    (rejected.select("reading_id", "meter_id", "household_id", "tariff_type", "original_ts", "event_ts",
                     "consumption_kwh", "source", "reject_reason", "raw_value", "kafka_partition",
                     "kafka_offset", "kafka_dt")
     .write.mode("overwrite").partitionBy("kafka_dt").parquet(cfg.REJECTED_READINGS))

    print("=" * 60)
    print(f"lues (raw)            : {total}")
    print(f"rejetées              : {n_rejected}")
    rejected.groupBy("reject_reason").count().orderBy(F.desc("count")).show(truncate=False)
    print(f"doublons supprimés    : {total - n_rejected - kept}")
    print(f"écrites (curated)     : {kept}")
    print("=" * 60)
    spark.stop()


if __name__ == "__main__":
    main()