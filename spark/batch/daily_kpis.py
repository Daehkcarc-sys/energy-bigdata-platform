"""
Étape 2 du batch quotidien : indicateurs quotidiens calculés à partir de la zone curated.

Lit   /datalake/curated/meter_readings/        (mesures valides, produit par clean_readings.py)
      /datalake/curated/rejected_readings/     (mesures rejetées, pour compter les mesures reçues mais invalides)
Écrit /datalake/analytics/daily/consumption_household_daily/   consommation par jour et par foyer
      /datalake/analytics/daily/consumption_tariff_daily/      consommation par jour et par type de tarif (Std / ToU)
      /datalake/analytics/daily/meter_availability_daily/      mesures reçues / attendues par compteur et par jour

Les indicateurs par groupe ACORN et l'effet du tarif dynamique demandent les tables de référence : étape suivante.

Usage :
    spark-submit spark/batch/daily_kpis.py
    spark-submit spark/batch/daily_kpis.py --day 2013-01-01
"""
import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, __file__.rsplit("/", 1)[0])
import config as cfg  # noqa: E402

# Motifs de rejet où la mesure a bien été reçue (identifiants et date lisibles) mais n'est pas exploitable
RECEIVED_BUT_INVALID = ["NULL_CONSUMPTION", "NAN_CONSUMPTION", "NEGATIVE_CONSUMPTION", "OUTLIER_CONSUMPTION"]


def build_spark():
    return (SparkSession.builder.appName("batch_daily_kpis")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate())


def consumption_household_daily(curated):
    return (curated.groupBy("reading_date", "household_id", "meter_id", "tariff_type")
            .agg(F.round(F.sum("consumption_kwh"), 4).alias("total_kwh"),
                 F.count("*").alias("readings"),
                 F.round(F.avg("consumption_kwh"), 4).alias("avg_kwh_per_reading"),
                 F.max("consumption_kwh").alias("max_kwh")))


def consumption_tariff_daily(household_daily):
    return (household_daily.groupBy("reading_date", "tariff_type")
            .agg(F.countDistinct("household_id").alias("households"),
                 F.round(F.sum("total_kwh"), 4).alias("total_kwh"))
            .withColumn("avg_kwh_per_household", F.round(F.col("total_kwh") / F.col("households"), 4)))


def meter_availability_daily(curated, rejected):
    """Reçues = valides + invalides (dédoublonnées sur compteur + horodatage). Attendues = 48 par jour."""
    valid = curated.select("meter_id", "household_id", "original_ts", F.lit(1).alias("is_valid"))
    invalid = (rejected.filter(F.col("reject_reason").isin(RECEIVED_BUT_INVALID))
               .select("meter_id", "household_id", F.col("original_ts").try_cast("timestamp").alias("original_ts"),
                       F.lit(0).alias("is_valid"))
               .filter("original_ts IS NOT NULL"))
    # Si la même mesure existe en valide et en invalide (rejeu), la version valide l'emporte
    per_reading = (valid.unionByName(invalid)
                   .groupBy("meter_id", "original_ts")
                   .agg(F.max("is_valid").alias("is_valid"), F.first("household_id").alias("household_id"))
                   .withColumn("reading_date", F.to_date("original_ts")))
    expected = cfg.EXPECTED_READINGS_PER_DAY
    return (per_reading.groupBy("reading_date", "meter_id")
            .agg(F.first("household_id").alias("household_id"),
                 F.count("*").alias("received_total"),
                 F.sum("is_valid").alias("received_valid"))
            .withColumn("received_invalid", F.col("received_total") - F.col("received_valid"))
            .withColumn("expected", F.lit(expected))
            .withColumn("availability_rate", F.round(F.least(F.lit(1.0), F.col("received_total") / expected), 4)))


def write(df, name):
    (df.write.mode("overwrite").partitionBy("reading_date").parquet(f"{cfg.ANALYTICS_DAILY}/{name}"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--day", help="ne traiter qu'un jour métier (AAAA-MM-JJ)")
    ap.add_argument("--curated", help="surcharge le chemin curated (tests)")
    ap.add_argument("--rejected", help="surcharge le chemin rejected (tests)")
    ap.add_argument("--out", help="surcharge la racine de sortie daily (tests)")
    args = ap.parse_args()
    if args.curated:
        cfg.CURATED_READINGS = args.curated
    if args.rejected:
        cfg.REJECTED_READINGS = args.rejected
    if args.out:
        cfg.ANALYTICS_DAILY = args.out

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    curated = spark.read.parquet(cfg.CURATED_READINGS)
    rejected = spark.read.parquet(cfg.REJECTED_READINGS)
    if args.day:
        curated = curated.filter(F.col("reading_date") == F.lit(args.day).cast("date"))
        rejected = rejected.filter(F.to_date(F.col("original_ts").try_cast("timestamp")) == F.lit(args.day).cast("date"))

    household_daily = consumption_household_daily(curated).cache()
    tariff_daily = consumption_tariff_daily(household_daily)
    availability = meter_availability_daily(curated, rejected)

    write(household_daily, "consumption_household_daily")
    write(tariff_daily, "consumption_tariff_daily")
    write(availability, "meter_availability_daily")

    print("=" * 60)
    tariff_daily.orderBy("reading_date", "tariff_type").show(20, truncate=False)
    availability.orderBy("reading_date", "meter_id").show(20, truncate=False)
    print("=" * 60)
    spark.stop()


if __name__ == "__main__":
    main()