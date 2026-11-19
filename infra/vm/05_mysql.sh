#!/usr/bin/env bash
# Reference VM — step 5: MySQL 8.0 — energy_db (Sqoop source/target) + Hive metastore + Airflow DB.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
source "$HERE/env.sh"

sudo DEBIAN_FRONTEND=noninteractive apt-get install -y mysql-server mysql-client
# local_infile: needed to load the seed CSVs; small buffer pool (VM memory budget §12.1)
sudo tee /etc/mysql/mysql.conf.d/energy.cnf > /dev/null <<'EOF'
[mysqld]
local_infile = 1
innodb_buffer_pool_size = 256M
max_connections = 200
explicit_defaults_for_timestamp = 1
[client]
local_infile = 1
EOF
sudo systemctl restart mysql 2>/dev/null || sudo service mysql restart

sudo mysql <<EOF
CREATE DATABASE IF NOT EXISTS ${MYSQL_DB} CHARACTER SET utf8mb4;
CREATE DATABASE IF NOT EXISTS hive_metastore CHARACTER SET latin1;
CREATE DATABASE IF NOT EXISTS airflow CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER IF NOT EXISTS '${MYSQL_ETL_USER}'@'localhost' IDENTIFIED BY '${MYSQL_ETL_PASSWORD}';
CREATE USER IF NOT EXISTS '${MYSQL_ETL_USER}'@'%'         IDENTIFIED BY '${MYSQL_ETL_PASSWORD}';
GRANT ALL PRIVILEGES ON ${MYSQL_DB}.* TO '${MYSQL_ETL_USER}'@'localhost', '${MYSQL_ETL_USER}'@'%';
CREATE USER IF NOT EXISTS 'hive'@'localhost' IDENTIFIED BY 'Hive#2026meta';
CREATE USER IF NOT EXISTS 'hive'@'%'         IDENTIFIED BY 'Hive#2026meta';
GRANT ALL PRIVILEGES ON hive_metastore.* TO 'hive'@'localhost', 'hive'@'%';
CREATE USER IF NOT EXISTS 'airflow'@'localhost' IDENTIFIED BY 'Airflow#2026';
GRANT ALL PRIVILEGES ON airflow.* TO 'airflow'@'localhost';
FLUSH PRIVILEGES;
EOF

# client config for the etl user (no password on the command line)
cat > ~/.my.cnf <<EOF
[client]
user=${MYSQL_ETL_USER}
password="${MYSQL_ETL_PASSWORD}"
local_infile=1
EOF
chmod 600 ~/.my.cnf

cd "$ROOT"
sudo mysql < mysql/schema.sql
mysql "$MYSQL_DB" < mysql/load_seeds.sql
echo "OK — energy_db ready (mysql $MYSQL_DB). Next: 06_flume.sh"
