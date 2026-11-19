-- ============================================================
-- 01_mysql_setup.sql  -  Partie de Lina Mansour (MySQL 8.0)
-- Lancer :  sudo mysql < 01_mysql_setup.sql
-- ============================================================
CREATE DATABASE IF NOT EXISTS energy_db;
USE energy_db;

-- Utilisateur utilisé par Sqoop (mot de passe = celui du fichier HDFS .mysql.pwd)
CREATE USER IF NOT EXISTS 'etl'@'localhost' IDENTIFIED BY 'etl_pwd';
GRANT ALL PRIVILEGES ON energy_db.* TO 'etl'@'localhost';
FLUSH PRIVILEGES;

-- ---------- Tables de référence (source de l'import Sqoop) ----------
-- Chaque table a updated_at : sert à l'import incrémental "lastmodified".

CREATE TABLE IF NOT EXISTS acorn_groups (
  acorn_group   VARCHAR(30) PRIMARY KEY,      -- ex: Affluent, Comfortable, Adversity
  description   VARCHAR(100),
  updated_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS tariffs (
  tariff_id     INT PRIMARY KEY,
  tariff_type   VARCHAR(10) NOT NULL,         -- 'Std' (fixe) ou 'ToU' (dynamique, dToU)
  period        VARCHAR(10) NOT NULL,         -- 'All', 'Low', 'Normal', 'High'
  price_p_kwh   DECIMAL(6,3) NOT NULL,        -- pence par kWh
  updated_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS households (
  household_id  VARCHAR(20) PRIMARY KEY,      -- ex: MAC000002 (texte !)
  acorn_group   VARCHAR(30),
  tariff_type   VARCHAR(10),                  -- 'Std' ou 'ToU'
  updated_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meters (
  meter_id      VARCHAR(20) PRIMARY KEY,
  meter_num     INT NOT NULL UNIQUE,          -- colonne NUMÉRIQUE pour sqoop --split-by
  household_id  VARCHAR(20) NOT NULL,
  install_date  DATE,
  status        VARCHAR(15) DEFAULT 'active', -- active / maintenance / offline
  updated_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  FOREIGN KEY (household_id) REFERENCES households(household_id)
);

-- ---------- Table cible de l'export Sqoop (indicateurs quotidiens) ----------
-- ATTENTION : cet ordre de colonnes = celui des CSV écrits par Spark (Mariem).
CREATE TABLE IF NOT EXISTS energy_kpi_daily (
  day                    DATE        NOT NULL,
  acorn_group            VARCHAR(30) NOT NULL,
  tariff_type            VARCHAR(10) NOT NULL,
  nb_households          INT,
  total_kwh              DECIMAL(14,3),
  avg_kwh_per_household  DECIMAL(10,3),
  high_price_kwh         DECIMAL(14,3),      -- conso pendant les heures de prix élevé (effet dToU)
  availability_rate      DECIMAL(5,2),       -- mesures reçues / attendues (%)
  PRIMARY KEY (day, acorn_group, tariff_type) -- clé unique requise par --update-key
);

-- ---------- Données de démonstration ----------
INSERT IGNORE INTO acorn_groups (acorn_group, description) VALUES
 ('Affluent','Foyers aisés'), ('Comfortable','Foyers confortables'), ('Adversity','Foyers en difficulté');

INSERT IGNORE INTO tariffs (tariff_id, tariff_type, period, price_p_kwh) VALUES
 (1,'Std','All',14.228), (2,'ToU','Low',3.99), (3,'ToU','Normal',11.76), (4,'ToU','High',67.20);

INSERT IGNORE INTO households (household_id, acorn_group, tariff_type) VALUES
 ('MAC000001','Affluent','Std'),   ('MAC000002','Affluent','ToU'),
 ('MAC000003','Comfortable','Std'),('MAC000004','Comfortable','ToU'),
 ('MAC000005','Adversity','Std'),  ('MAC000006','Adversity','ToU');

INSERT IGNORE INTO meters (meter_id, meter_num, household_id, install_date) VALUES
 ('MAC000001',1,'MAC000001','2011-10-01'), ('MAC000002',2,'MAC000002','2011-10-01'),
 ('MAC000003',3,'MAC000003','2011-10-01'), ('MAC000004',4,'MAC000004','2011-10-01'),
 ('MAC000005',5,'MAC000005','2011-10-01'), ('MAC000006',6,'MAC000006','2011-10-01');

-- ---------- (Optionnel) Charger les 5 567 foyers réels du dataset Kaggle ----------
-- Fichier informations_households.csv : LCLid, stdorToU, Acorn, Acorn_grouped, file
-- 1) CREATE TABLE stg_hh (LCLid VARCHAR(20), stdorToU VARCHAR(10), Acorn VARCHAR(30), Acorn_grouped VARCHAR(30), file VARCHAR(30));
-- 2) LOAD DATA LOCAL INFILE 'informations_households.csv' INTO TABLE stg_hh
--      FIELDS TERMINATED BY ',' IGNORE 1 LINES;   (mysql --local-infile=1)
-- 3) INSERT IGNORE INTO households (household_id, acorn_group, tariff_type)
--      SELECT LCLid, Acorn_grouped, stdorToU FROM stg_hh;
-- 4) INSERT IGNORE INTO meters (meter_id, meter_num, household_id)
--      SELECT LCLid, CAST(SUBSTRING(LCLid,4) AS UNSIGNED), LCLid FROM stg_hh;

-- ---------- Vérification ----------
SELECT 'households' t, COUNT(*) n FROM households UNION ALL
SELECT 'meters', COUNT(*) FROM meters UNION ALL
SELECT 'tariffs', COUNT(*) FROM tariffs UNION ALL
SELECT 'acorn_groups', COUNT(*) FROM acorn_groups;