# Superset configuration for the demo VM (copied to $SUPERSET_HOME by 10_superset.sh)
import os

SUPERSET_HOME = os.environ.get("SUPERSET_HOME", "/opt/bigdata/data/superset")
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "energy-platform-demo-secret-change-me-2026")
SQLALCHEMY_DATABASE_URI = f"sqlite:///{SUPERSET_HOME}/superset.db?check_same_thread=false"
SUPERSET_WEBSERVER_PORT = 8089          # 8088 is the YARN ResourceManager UI

# Hive queries take seconds (Tez): cache chart results for 25 s, shorter than the
# 30 s refresh of the real-time dashboard
DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 25,
}
SQLLAB_TIMEOUT = 300
SUPERSET_WEBSERVER_TIMEOUT = 300
ROW_LIMIT = 50000
FEATURE_FLAGS = {"DASHBOARD_RBAC": False}
# Hive has no native time zone: values are UTC
DEFAULT_TIME_FILTER = "No filter"
