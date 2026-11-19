-- Real-time zone: outputs of spark/realtime_kpis.py (Flux 4), read by the Superset
-- dashboard "Suivi énergétique en temps réel". New partitions: hive/repair_partitions.sql
CREATE DATABASE IF NOT EXISTS energy;
USE energy;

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
