"""Configuration centrale du batch Spark (Mariem). Tout est surchargeable par variable d'environnement."""
import os

HDFS_URI = os.getenv("HDFS_URI", "hdfs://localhost:9000")

# Zone brute (écrite par spark/raw_archiver.py d'Amine)
RAW_READINGS = os.getenv("RAW_READINGS", f"{HDFS_URI}/datalake/raw/meter_readings")

# Zone nettoyée
CURATED_READINGS = os.getenv("CURATED_READINGS", f"{HDFS_URI}/datalake/curated/meter_readings")
REJECTED_READINGS = os.getenv("REJECTED_READINGS", f"{HDFS_URI}/datalake/curated/rejected_readings")

# Règles de validation
MAX_KWH_PER_INTERVAL = float(os.getenv("MAX_KWH_PER_INTERVAL", "10.0"))  # au-delà : valeur aberrante
LONDON_TS_MIN = os.getenv("LONDON_TS_MIN", "2011-01-01")  # bornes de original_ts pour source=london_smart_meter
LONDON_TS_MAX = os.getenv("LONDON_TS_MAX", "2014-12-31")

# Zone agrégée (indicateurs quotidiens du batch)
ANALYTICS_DAILY = os.getenv("ANALYTICS_DAILY", f"{HDFS_URI}/datalake/analytics/daily")

# Disponibilité : London Smart Meter = 1 relevé / 30 min => 48 relevés attendus par compteur et par jour
EXPECTED_READINGS_PER_DAY = int(os.getenv("EXPECTED_READINGS_PER_DAY", "48"))

# --- Table energy_kpi_daily (exportée vers MySQL par le sqoop export de Lina) ---
ENERGY_KPI_DAILY = os.getenv("ENERGY_KPI_DAILY", f"{HDFS_URI}/datalake/analytics/energy_kpi_daily")          # Parquet, partition day=
ENERGY_KPI_DAILY_CSV = os.getenv("ENERGY_KPI_DAILY_CSV", f"{HDFS_URI}/datalake/analytics/energy_kpi_daily_csv")  # CSV sans en-tête

# Tables de référence importées par Sqoop (un dossier par table, CSV sans en-tête)
REF_ROOT = os.getenv("REF_ROOT", f"{HDFS_URI}/datalake/raw")
ACORN_COLUMN = os.getenv("ACORN_COLUMN", "acorn_grouped")   # "acorn_grouped" (3 groupes) ou "acorn" (catégories fines)
ACTIVE_STATUS = os.getenv("ACTIVE_STATUS", "ACTIVE")

# Heures de prix élevé : HYPOTHÈSE PAR DÉFAUT, tariffs.csv ne contient pas de plages horaires.
# Format "début-fin" (heure de début incluse, fin exclue), plusieurs plages séparées par une virgule.
HIGH_PRICE_HOURS = os.getenv("HIGH_PRICE_HOURS", "17-20")
# True : original_ts = fin de l'intervalle (cas du dataset London) ; l'heure testée est alors celle du début du relevé
TS_IS_INTERVAL_END = os.getenv("TS_IS_INTERVAL_END", "true").lower() == "true"