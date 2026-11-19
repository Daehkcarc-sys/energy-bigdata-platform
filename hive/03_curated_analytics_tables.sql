-- Curated and analytics zones: Parquet written by spark/batch/daily_batch.py.
-- Types match the Parquet files exactly (int32 -> INT, int64 -> BIGINT, date32 -> DATE).
USE energy;

-- ---------------------------------------------------------------- curated zone
CREATE EXTERNAL TABLE IF NOT EXISTS curated_meter_readings (
  meter_id STRING, reading_id STRING, reading_ts TIMESTAMP, consumption_kwh DOUBLE,
  emitted_at STRING, source STRING, region_id INT, household_id STRING, tariff_type STRING,
  acorn_grouped STRING, region_name STRING, price_eur_per_kwh DOUBLE, threshold_kwh DOUBLE,
  hour INT, over_threshold BOOLEAN
)
PARTITIONED BY (day STRING)
STORED AS PARQUET
LOCATION '/datalake/curated/meter_readings';

CREATE EXTERNAL TABLE IF NOT EXISTS curated_gateway_events (
  event_type STRING, log_level STRING, event_ts STRING, household_id STRING, meter_id STRING,
  status STRING, reading_id STRING, original_ts STRING, tariff_type STRING, consumption_kwh DOUBLE,
  error_code STRING, reason STRING
)
PARTITIONED BY (day STRING)
STORED AS PARQUET
LOCATION '/datalake/curated/gateway_events';

-- ---------------------------------------------------------------- analytics zone
CREATE EXTERNAL TABLE IF NOT EXISTS consumption_hourly (
  day DATE, hour INT, region_id INT, region_name STRING, total_kwh DOUBLE, households BIGINT,
  avg_kwh_per_household DOUBLE
)
STORED AS PARQUET
LOCATION '/datalake/analytics/consumption_hourly';

CREATE EXTERNAL TABLE IF NOT EXISTS consumption_daily_household (
  household_id STRING, meter_id STRING, region_id INT, region_name STRING, tariff_type STRING,
  acorn_grouped STRING, threshold_kwh DOUBLE, price_eur_per_kwh DOUBLE, total_kwh DOUBLE,
  peak_kwh DOUBLE, readings BIGINT, readings_over_threshold BIGINT, peak_ts TIMESTAMP,
  reference_daily_kwh DOUBLE, deviation_pct DOUBLE, cost_eur DOUBLE, completeness DOUBLE
)
PARTITIONED BY (day STRING)
STORED AS PARQUET
LOCATION '/datalake/analytics/consumption_daily_household';

CREATE EXTERNAL TABLE IF NOT EXISTS consumption_daily_region (
  day DATE, region_id INT, region_name STRING, households BIGINT, total_kwh DOUBLE,
  avg_kwh_per_household DOUBLE, peak_kwh DOUBLE, cost_eur DOUBLE, readings_received BIGINT,
  threshold_alerts BIGINT
)
STORED AS PARQUET
LOCATION '/datalake/analytics/consumption_daily_region';

CREATE EXTERNAL TABLE IF NOT EXISTS anomalies (
  day DATE, reading_ts TIMESTAMP, reading_id STRING, meter_id STRING, household_id STRING,
  region_id INT, region_name STRING, tariff_type STRING, consumption_kwh DOUBLE,
  threshold_kwh DOUBLE, hh_avg_kwh DOUBLE, zscore DOUBLE, anomaly_type STRING
)
STORED AS PARQUET
LOCATION '/datalake/analytics/anomalies';

CREATE EXTERNAL TABLE IF NOT EXISTS gateway_daily (
  meter_id STRING, log_received BIGINT, invalid_readings BIGINT, gateway_errors BIGINT,
  disconnections BIGINT, log_alerts BIGINT, household_id STRING, region_id INT, expected INT,
  log_availability_rate DOUBLE
)
PARTITIONED BY (day STRING)
STORED AS PARQUET
LOCATION '/datalake/analytics/gateway_daily';

-- same content as the MySQL table energy_kpi_daily (filled by sqoop export)
CREATE EXTERNAL TABLE IF NOT EXISTS energy_kpi_daily (
  day DATE, region_id INT, region_name STRING, households BIGINT, total_kwh DOUBLE,
  avg_kwh_per_household DOUBLE, peak_kwh DOUBLE, readings_received BIGINT, readings_expected BIGINT,
  availability_rate DOUBLE, invalid_readings BIGINT, gateway_errors BIGINT, disconnections BIGINT,
  threshold_alerts BIGINT, computed_at STRING
)
STORED AS PARQUET
LOCATION '/datalake/analytics/energy_kpi_daily';
