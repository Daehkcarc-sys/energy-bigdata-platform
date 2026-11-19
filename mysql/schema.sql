-- energy_db: reference data (Sqoop import source) and daily KPIs (Sqoop export target).
-- Column order matters: Sqoop writes/reads text files by position.
CREATE DATABASE IF NOT EXISTS energy_db CHARACTER SET utf8mb4;
USE energy_db;

CREATE TABLE IF NOT EXISTS regions (
  region_id    INT          NOT NULL PRIMARY KEY,
  region_name  VARCHAR(64)  NOT NULL,
  updated_at   TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS tariffs (
  tariff_type          VARCHAR(8)    NOT NULL PRIMARY KEY,    -- Std / ToU
  label                VARCHAR(128)  NOT NULL,
  price_eur_per_kwh    DECIMAL(6,4)  NOT NULL,
  max_kwh_per_interval DECIMAL(6,3)  NOT NULL,                -- alert threshold per 30-min reading
  updated_at           TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS households (
  household_id   VARCHAR(16)  NOT NULL PRIMARY KEY,           -- MAC000002
  region_id      INT          NOT NULL,
  tariff_type    VARCHAR(8)   NOT NULL,
  acorn          VARCHAR(16),
  acorn_grouped  VARCHAR(32),
  updated_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  CONSTRAINT fk_hh_region FOREIGN KEY (region_id) REFERENCES regions (region_id),
  CONSTRAINT fk_hh_tariff FOREIGN KEY (tariff_type) REFERENCES tariffs (tariff_type)
);

CREATE TABLE IF NOT EXISTS meters (
  meter_num     INT          NOT NULL PRIMARY KEY,            -- numeric: Sqoop --split-by
  meter_id      VARCHAR(16)  NOT NULL UNIQUE,                 -- MTR000002
  household_id  VARCHAR(16)  NOT NULL,
  status        VARCHAR(16)  NOT NULL DEFAULT 'ACTIVE',
  updated_at    TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  CONSTRAINT fk_meter_hh FOREIGN KEY (household_id) REFERENCES households (household_id),
  INDEX idx_meters_updated (updated_at)
);

-- filled by `sqoop export` at the end of the Airflow DAG (one row per day and region)
CREATE TABLE IF NOT EXISTS energy_kpi_daily (
  day                    DATE          NOT NULL,
  region_id              INT           NOT NULL,
  region_name            VARCHAR(64),
  households             INT,
  total_kwh              DECIMAL(12,3),
  avg_kwh_per_household  DECIMAL(10,3),
  peak_kwh               DECIMAL(8,3),
  readings_received      INT,
  readings_expected      INT,
  availability_rate      DECIMAL(6,4),
  invalid_readings       INT,
  gateway_errors         INT,
  disconnections         INT,
  threshold_alerts       INT,
  computed_at            VARCHAR(32),
  PRIMARY KEY (day, region_id)
);
