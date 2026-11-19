-- ============================================================
-- 03_hive_ddl.sql  -  Partie de Lina Mansour : tables Hive (externes)
-- Lancer :  beeline -u jdbc:hive2://localhost:10000 -f 03_hive_ddl.sql
-- Principe : Hive ne déplace PAS les données, il lit les fichiers HDFS en place.
-- ============================================================
CREATE DATABASE IF NOT EXISTS energy;
USE energy;

-- ---------- Zone BRUTE : tables importées par Sqoop (texte, séparateur virgule) ----------
-- Ordre des colonnes = ordre des colonnes MySQL.
CREATE EXTERNAL TABLE IF NOT EXISTS acorn_groups (
  acorn_group STRING, description STRING, updated_at TIMESTAMP)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS '\\N'
STORED AS TEXTFILE LOCATION '/datalake/raw/acorn_groups';

CREATE EXTERNAL TABLE IF NOT EXISTS tariffs (
  tariff_id INT, tariff_type STRING, period STRING,
  price_p_kwh DECIMAL(6,3), updated_at TIMESTAMP)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS '\\N'
STORED AS TEXTFILE LOCATION '/datalake/raw/tariffs';

CREATE EXTERNAL TABLE IF NOT EXISTS households (
  household_id STRING, acorn_group STRING, tariff_type STRING, updated_at TIMESTAMP)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS '\\N'
STORED AS TEXTFILE LOCATION '/datalake/raw/households';

CREATE EXTERNAL TABLE IF NOT EXISTS meters (
  meter_id STRING, meter_num INT, household_id STRING,
  install_date DATE, status STRING, updated_at TIMESTAMP)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' NULL DEFINED AS '\\N'
STORED AS TEXTFILE LOCATION '/datalake/raw/meters';

-- ---------- Zone AGRÉGÉE : indicateurs quotidiens (Parquet écrit par Spark batch) ----------
-- Partitionnée par jour. day est la colonne de partition (donc absente de la liste de colonnes).
-- Spark doit écrire dans /datalake/analytics/energy_kpi_daily/day=AAAA-MM-JJ/
CREATE EXTERNAL TABLE IF NOT EXISTS energy_kpi_daily (
  acorn_group STRING, tariff_type STRING, nb_households INT,
  total_kwh DECIMAL(14,3), avg_kwh_per_household DECIMAL(10,3),
  high_price_kwh DECIMAL(14,3), availability_rate DECIMAL(5,2))
PARTITIONED BY (day DATE)
STORED AS PARQUET LOCATION '/datalake/analytics/energy_kpi_daily';

-- À lancer après chaque chargement Spark (tâche hive_msck_repair du DAG Airflow) :
MSCK REPAIR TABLE energy_kpi_daily;

-- ---------- Vérifications ----------
SELECT COUNT(*) FROM households;
SELECT status, COUNT(*) FROM meters GROUP BY status;
SELECT h.acorn_group, h.tariff_type, COUNT(*) nb_compteurs
FROM meters m JOIN households h ON m.household_id = h.household_id
GROUP BY h.acorn_group, h.tariff_type;
SHOW TABLES;

-- NB : les tables curated (mesures, logs) sont à définir avec Amine (mesures)
-- et Maryem (logs) une fois leurs schémas figés.