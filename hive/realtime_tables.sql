-- External Hive tables over the outputs of Amine's streaming jobs.
-- Hand-off for Lina (Hive DDL) and Mariem (Superset "Suivi énergétique en temps réel").
-- After new partitions appear: MSCK REPAIR TABLE <table>;  (done by the Airflow DAG)
CREATE DATABASE IF NOT EXISTS energy;
USE energy;

-- Flux 1: raw zone, one JSON line per Kafka message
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
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/datalake/raw/meter_readings';

-- Flux 4: network-wide indicators per 5-minute window
CREATE EXTERNAL TABLE IF NOT EXISTS rt_energy_kpi_5min (
  window_start          TIMESTAMP,
  window_end            TIMESTAMP,
  total_kwh             DOUBLE,
  readings              BIGINT,
  active_meters         BIGINT,
  active_households     BIGINT,
  avg_kwh_per_household DOUBLE,
  avg_kwh_per_reading   DOUBLE,
  est_total_power_kw    DOUBLE
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/datalake/analytics/realtime/energy_kpi_5min';

-- Flux 4: per-meter indicators per 5-minute window
CREATE EXTERNAL TABLE IF NOT EXISTS rt_meter_kpi_5min (
  window_start TIMESTAMP,
  window_end   TIMESTAMP,
  meter_id     STRING,
  household_id STRING,
  tariff_type  STRING,
  total_kwh    DOUBLE,
  readings     BIGINT,
  max_kwh      DOUBLE
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/datalake/analytics/realtime/meter_kpi_5min';

-- Flux 4: alerts (also published in the Kafka topic energy_alerts)
CREATE EXTERNAL TABLE IF NOT EXISTS rt_energy_alerts (
  alert_id        STRING,
  alert_type      STRING,
  severity        STRING,
  meter_id        STRING,
  household_id    STRING,
  event_ts        TIMESTAMP,
  detected_at     TIMESTAMP,
  consumption_kwh DOUBLE,
  reference_kwh   DOUBLE,
  threshold_kwh   DOUBLE,
  message         STRING
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/datalake/analytics/realtime/energy_alerts';

MSCK REPAIR TABLE raw_meter_readings;
MSCK REPAIR TABLE rt_energy_kpi_5min;
MSCK REPAIR TABLE rt_meter_kpi_5min;
MSCK REPAIR TABLE rt_energy_alerts;
