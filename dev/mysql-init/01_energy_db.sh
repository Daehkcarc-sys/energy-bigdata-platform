#!/bin/bash
# Run once by the mysql:8 entrypoint (empty data dir): schema, etl user, seed data.
set -e
M=(mysql -uroot "-p${MYSQL_ROOT_PASSWORD}" --protocol=socket)
cd /project
"${M[@]}" < mysql/schema.sql
"${M[@]}" -e "CREATE USER IF NOT EXISTS 'etl'@'%' IDENTIFIED BY 'Etl#2026energy';
              GRANT ALL PRIVILEGES ON energy_db.* TO 'etl'@'%'; FLUSH PRIVILEGES;"
"${M[@]}" --local-infile=1 energy_db < mysql/load_seeds.sql
