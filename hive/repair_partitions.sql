-- Register the partitions written since the last run (Airflow task hive_msck_repair).
-- SYNC PARTITIONS also drops partitions whose folder was removed (batch overwrite).
USE energy;
MSCK REPAIR TABLE raw_meter_readings SYNC PARTITIONS;
MSCK REPAIR TABLE raw_meter_logs SYNC PARTITIONS;
MSCK REPAIR TABLE rt_energy_kpi_5min SYNC PARTITIONS;
MSCK REPAIR TABLE rt_meter_kpi_5min SYNC PARTITIONS;
MSCK REPAIR TABLE rt_energy_alerts SYNC PARTITIONS;
MSCK REPAIR TABLE curated_meter_readings SYNC PARTITIONS;
MSCK REPAIR TABLE curated_gateway_events SYNC PARTITIONS;
MSCK REPAIR TABLE consumption_daily_household SYNC PARTITIONS;
MSCK REPAIR TABLE gateway_daily SYNC PARTITIONS;
