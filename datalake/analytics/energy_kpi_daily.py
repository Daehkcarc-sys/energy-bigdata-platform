"""
Étape 3 du batch quotidien : table energy_kpi_daily (clé : day, acorn_group, tariff_type).

Colonnes, dans l'ordre exact attendu par le sqoop export :
    day, acorn_group, tariff_type, nb_households, total_kwh, avg_kwh_per_household, high_price_kwh, availability_rate

Lit   curated + rejected (mesures)  et  households / meters (tables de référence importées par Sqoop)
Écrit /datalake/analytics/energy_kpi_daily/day=AAAA-MM-JJ/   (Parquet, pour Hive)
      /datalake/analytics/energy_kpi_daily_csv/              (CSV sans en-tête, pour sqoop export)
      /datalake/analytics/daily/silent_meters_daily/         (compteurs actifs sans aucune mesure ce jour-là)

Usage :
    spark-submit spark/batch/energy_kpi_daily.py                                  # HDFS : tables Sqoop, sans en-tête
    spark-submit spark/batch/energy_kpi_daily.py --day 2013-01-01                 # un seul jour (cas du DAG Airflow)
    python spark/batch/energy_kpi_daily.py --seeds data/seeds                     # test local : CSV avec en-tête
"""
import argparse
import os
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config as cfg  # noqa: E402
from daily_kpis import build_spark, meter_availability_daily  # noqa: E402

# Même ordre de colonnes que les tables MySQL / data/seeds/
HOUSEHOLDS_SCHEMA = StructType([
    StructField("household_id", StringType()), StructField("region_id", IntegerType()),
    StructField("tariff_type", StringType()), StructField("acorn", StringType()),
    StructField("acorn_grouped", StringType()), StructField("updated_at", StringType())])
METERS_SCHEMA = StructType([
    StructField("meter_num", IntegerType()), StructField("meter_id", StringType()),
    StructField("household_id", StringType()), StructField("status", StringType()),
    StructField("updated_at", StringType())])


def read_ref(spark, name, schema, seeds, sep):
    """Seeds locales : <seeds>/<name>.csv avec en-tête. HDFS (Sqoop) : <REF_ROOT>/<name>/ sans en-tête."""
    reader = spark.read.schema(schema).option("sep", sep)
    if seeds:
        return reader.option("header", "true").csv(f"{seeds}/{name}.csv")
    return reader.option("header", "false").csv(f"{cfg.REF_ROOT}/{name}")


def clean_str(c):
    """Chaîne vide ou 'null' (valeur NULL écrite par Sqoop) -> NULL."""
    t = F.trim(F.col(c))
    return F.when((t == "") | (F.lower(t) == "null"), F.lit(None)).otherwise(t)


def latest_version(df, key):
    w = Window.partitionBy(key).orderBy(F.col("updated_at").try_cast("timestamp").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def households_ref(spark, seeds, sep):
    hh = latest_version(read_ref(spark, "households", HOUSEHOLDS_SCHEMA, seeds, sep), "household_id")
    return hh.select("household_id",
                     clean_str("tariff_type").alias("ref_tariff"),
                     F.coalesce(clean_str(cfg.ACORN_COLUMN), F.lit("Unknown")).alias("acorn_group"))


def meters_ref(spark, hh, seeds, sep):
    m = latest_version(read_ref(spark, "meters", METERS_SCHEMA, seeds, sep), "meter_id")
    m = m.filter(F.upper(F.trim(F.col("status"))) == cfg.ACTIVE_STATUS.upper())
    return (m.select("meter_id", "household_id").join(hh, "household_id", "left")
            .select("meter_id", "household_id",
                    F.coalesce("acorn_group", F.lit("Unknown")).alias("acorn_group"),
                    F.coalesce("ref_tariff", F.lit("Unknown")).alias("tariff")))


def high_price_condition():
    """True si le relevé tombe dans une plage de prix élevé (voir HIGH_PRICE_HOURS dans config.py)."""
    if cfg.TS_IS_INTERVAL_END:
        start = F.timestamp_seconds(F.unix_timestamp("original_ts") - F.col("interval_minutes") * 60)
    else:
        start = F.col("original_ts")
    hour = F.hour(start)
    cond = F.lit(False)
    for part in cfg.HIGH_PRICE_HOURS.split(","):
        a, b = (int(x) for x in part.strip().split("-"))
        cond = cond | ((hour >= a) & (hour < b))
    return cond


def build_kpis(curated, rejected, hh, meters):
    expected = cfg.EXPECTED_READINGS_PER_DAY

    # Consommation (mesures valides uniquement)
    cons = (curated.join(hh, "household_id", "left")
            .withColumn("acorn_group", F.coalesce("acorn_group", F.lit("Unknown")))
            .withColumn("tariff", F.coalesce("ref_tariff", "tariff_type"))
            .groupBy("reading_date", "acorn_group", "tariff")
            .agg(F.countDistinct("household_id").alias("nb_households"),
                 F.sum("consumption_kwh").alias("total_kwh"),
                 F.sum(F.when(high_price_condition(), F.col("consumption_kwh")).otherwise(0.0)).alias("high_price_kwh")))

    # Disponibilité : on part des compteurs ACTIVE de la base, pour compter aussi ceux qui n'ont rien envoyé
    avail = meter_availability_daily(curated, rejected)
    days = avail.select("reading_date").distinct()
    per_meter = (meters.crossJoin(days)
                 .join(avail.select("reading_date", "meter_id", "received_total"), ["reading_date", "meter_id"], "left")
                 .withColumn("received", F.coalesce("received_total", F.lit(0))).cache())
    silent = per_meter.filter("received = 0").select("reading_date", "meter_id", "household_id", "acorn_group", "tariff")
    avail_group = (per_meter.groupBy("reading_date", "acorn_group", "tariff")
                   .agg(F.sum("received").alias("received"), F.count("*").alias("nb_meters"))
                   .withColumn("availability_rate",
                               F.least(F.lit(1.0), F.col("received") / (F.col("nb_meters") * expected))))

    kpi = (cons.join(avail_group, ["reading_date", "acorn_group", "tariff"], "full_outer")
           .select(F.col("reading_date").alias("day"), "acorn_group", F.col("tariff").alias("tariff_type"),
                   F.coalesce("nb_households", F.lit(0)).cast("int").alias("nb_households"),
                   F.round(F.coalesce("total_kwh", F.lit(0.0)), 4).alias("total_kwh"),
                   F.col("nb_households").alias("_nb"), F.col("total_kwh").alias("_tot"),
                   F.round(F.coalesce("high_price_kwh", F.lit(0.0)), 4).alias("high_price_kwh"),
                   F.round(F.coalesce("availability_rate", F.lit(0.0)), 4).alias("availability_rate"))
           .withColumn("avg_kwh_per_household",
                       F.round(F.coalesce(F.try_divide(F.col("_tot"), F.col("_nb")), F.lit(0.0)), 4))
           .select("day", "acorn_group", "tariff_type", "nb_households", "total_kwh",
                   "avg_kwh_per_household", "high_price_kwh", "availability_rate"))
    return kpi, silent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--day", help="ne traiter qu'un jour métier (AAAA-MM-JJ)")
    ap.add_argument("--seeds", help="dossier data/seeds (CSV avec en-tête) au lieu des tables Sqoop de HDFS")
    ap.add_argument("--sep", default=",", help="séparateur des CSV de référence")
    ap.add_argument("--curated", help="surcharge le chemin curated (tests)")
    ap.add_argument("--rejected", help="surcharge le chemin rejected (tests)")
    args = ap.parse_args()
    if args.curated:
        cfg.CURATED_READINGS = args.curated
    if args.rejected:
        cfg.REJECTED_READINGS = args.rejected

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    curated = spark.read.parquet(cfg.CURATED_READINGS)
    rejected = spark.read.parquet(cfg.REJECTED_READINGS)
    if args.day:
        d = F.lit(args.day).cast("date")
        curated = curated.filter(F.col("reading_date") == d)
        rejected = rejected.filter(F.to_date(F.col("original_ts").try_cast("timestamp")) == d)

    hh = households_ref(spark, args.seeds, args.sep)
    meters = meters_ref(spark, hh, args.seeds, args.sep)
    kpi, silent = build_kpis(curated, rejected, hh, meters)
    kpi = kpi.cache()

    kpi.write.mode("overwrite").partitionBy("day").parquet(cfg.ENERGY_KPI_DAILY)
    silent.write.mode("overwrite").partitionBy("reading_date").parquet(f"{cfg.ANALYTICS_DAILY}/silent_meters_daily")

    # CSV pour Sqoop : sans en-tête, ordre exact des colonnes, décimaux écrits sans notation scientifique
    csv_out = kpi.select(F.col("day").cast("string").alias("day"), "acorn_group", "tariff_type", "nb_households",
                         *[F.col(c).cast("decimal(18,4)").alias(c) for c in
                           ("total_kwh", "avg_kwh_per_household", "high_price_kwh", "availability_rate")])
    csv_out.coalesce(1).write.mode("overwrite").option("header", "false").csv(cfg.ENERGY_KPI_DAILY_CSV)

    print("=" * 60)
    kpi.orderBy("day", "acorn_group", "tariff_type").show(50, truncate=False)
    print("compteurs silencieux (jour x compteur) :", silent.count())
    print("=" * 60)
    spark.stop()


if __name__ == "__main__":
    main()