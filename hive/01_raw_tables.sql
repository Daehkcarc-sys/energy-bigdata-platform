-- Raw zone: external tables over the data written by the three ingestion tools.
-- Nothing is copied: dropping a table never deletes the HDFS files (EXTERNAL).
CREATE DATABASE IF NOT EXISTS energy COMMENT 'Plateforme de suivi energetique';
USE energy;

-- Flux 1 — Kafka meter_readings archived by spark/raw_archiver.py (one JSON line per message)
CREATE EXTERNAL TABLE IF NOT EXISTS raw_meter_readings (
  reading_id       STRING,
  meter_id         STRING,
  household_id     STRING,
  tariff_type      STRING,
  original_ts      STRING,
  event_ts         STRING,
  consumption_kwh  DOUBLE,
  interval_minutes INT,
  source           STRING,
  raw_value        STRING,
  kafka_partition  INT,
  kafka_offset     BIGINT,
  kafka_ts         STRING
)
PARTITIONED BY (dt STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/datalake/raw/meter_readings';

-- Flux 2 — Flume: gateway logs (JSON lines), one folder per day
CREATE EXTERNAL TABLE IF NOT EXISTS raw_meter_logs (
  event_type       STRING,
  log_level        STRING,
  event_ts         STRING,
  household_id     STRING,
  meter_id         STRING,
  status           STRING,
  source           STRING,
  reading_id       STRING,
  original_ts      STRING,
  tariff_type      STRING,
  consumption_kwh  DOUBLE,
  interval_minutes INT,
  error_code       STRING,
  reason           STRING,
  threshold_kwh    DOUBLE,
  expected_outage_slots INT
)
PARTITIONED BY (dt STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/datalake/raw/meter_logs';

-- Flux 3 — Sqoop imports of MySQL energy_db (comma-separated text, \N = NULL)
CREATE EXTERNAL TABLE IF NOT EXISTS ref_regions (
  region_id INT, region_name STRING, updated_at STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/datalake/raw/regions';

CREATE EXTERNAL TABLE IF NOT EXISTS ref_tariffs (
  tariff_type STRING, label STRING, price_eur_per_kwh DOUBLE, max_kwh_per_interval DOUBLE, updated_at STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/datalake/raw/tariffs';

CREATE EXTERNAL TABLE IF NOT EXISTS ref_households (
  household_id STRING, region_id INT, tariff_type STRING, acorn STRING, acorn_grouped STRING, updated_at STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/datalake/raw/households';

CREATE EXTERNAL TABLE IF NOT EXISTS ref_meters (
  meter_num INT, meter_id STRING, household_id STRING, status STRING, updated_at STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
LOCATION '/datalake/raw/meters';
