-- Load data/seeds/*.csv (produced by producer/prepare_dataset.py) into energy_db.
-- Run from the project root:  mysql --local-infile=1 -u etl -p energy_db < mysql/load_seeds.sql
USE energy_db;
SET FOREIGN_KEY_CHECKS = 0;
TRUNCATE TABLE meters;
TRUNCATE TABLE households;
TRUNCATE TABLE tariffs;
TRUNCATE TABLE regions;
SET FOREIGN_KEY_CHECKS = 1;

LOAD DATA LOCAL INFILE 'data/seeds/regions.csv' INTO TABLE regions
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' LINES TERMINATED BY '\n' IGNORE 1 LINES
  (region_id, region_name, @ignored) SET updated_at = NOW();

LOAD DATA LOCAL INFILE 'data/seeds/tariffs.csv' INTO TABLE tariffs
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' LINES TERMINATED BY '\n' IGNORE 1 LINES
  (tariff_type, label, price_eur_per_kwh, max_kwh_per_interval, @ignored) SET updated_at = NOW();

LOAD DATA LOCAL INFILE 'data/seeds/households.csv' INTO TABLE households
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' LINES TERMINATED BY '\n' IGNORE 1 LINES
  (household_id, region_id, tariff_type, acorn, acorn_grouped, @ignored) SET updated_at = NOW();

LOAD DATA LOCAL INFILE 'data/seeds/meters.csv' INTO TABLE meters
  FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' LINES TERMINATED BY '\n' IGNORE 1 LINES
  (meter_num, meter_id, household_id, status, @ignored) SET updated_at = NOW();

SELECT 'regions' AS tbl, COUNT(*) AS n FROM regions
UNION ALL SELECT 'tariffs', COUNT(*) FROM tariffs
UNION ALL SELECT 'households', COUNT(*) FROM households
UNION ALL SELECT 'meters', COUNT(*) FROM meters;
