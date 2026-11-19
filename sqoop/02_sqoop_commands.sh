#!/usr/bin/env bash
# ============================================================
# 02_sqoop_commands.sh  -  Partie de Lina Mansour
# Flux 3 : MySQL -> HDFS (import incrémental) et HDFS -> MySQL (export)
# À exécuter ÉTAPE PAR ÉTAPE (copier-coller), pas d'un seul coup.
# Prérequis : HDFS + YARN démarrés (jps), MySQL démarré, 01_mysql_setup.sql exécuté.
# ============================================================

# ---------- ÉTAPE 0 : variables d'environnement (Java 8 pour Hadoop/Sqoop) ----------
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export HADOOP_HOME=~/hadoop-3.3.6
export SQOOP_HOME=~/sqoop-1.4.7.bin__hadoop-2.6.0
export HADOOP_COMMON_HOME=$HADOOP_HOME HADOOP_MAPRED_HOME=$HADOOP_HOME
export PATH=$PATH:$HADOOP_HOME/bin:$SQOOP_HOME/bin

# ---------- ÉTAPE 1 : installer Sqoop (voir chapitre 6.4) ----------
# tar -xzf sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz
cp ~/jars/mysql-connector-j-8.*.jar $SQOOP_HOME/lib/
cp ~/jars/commons-lang-2.6.jar      $SQOOP_HOME/lib/   # évite NoClassDefFoundError (Hadoop 3)
sqoop version

# ---------- ÉTAPE 2 : tester la connexion à MySQL ----------
# (si -P/--password-file pas encore créé, utiliser temporairement --password etl_pwd)
sqoop list-tables --connect jdbc:mysql://localhost:3306/energy_db \
  --username etl --password etl_pwd

# ---------- ÉTAPE 3 : fichier mot de passe sur HDFS (obligatoire pour Airflow) ----------
hdfs dfs -mkdir -p /user/etl /datalake/raw
echo -n "etl_pwd" | hdfs dfs -put -f - /user/etl/.mysql.pwd
hdfs dfs -chmod 400 /user/etl/.mysql.pwd

# ---------- ÉTAPE 4 : créer les 4 jobs d'import incrémental ----------
# Petites tables : -m 1 (pas besoin de split). meters : --split-by meter_num (colonne numérique).
CONN="jdbc:mysql://localhost:3306/energy_db"
AUTH="--username etl --password-file /user/etl/.mysql.pwd"
INC="--incremental lastmodified --check-column updated_at"
NULLS="--null-string \\N --null-non-string \\N"

sqoop job --create imp_acorn_groups -- import --connect $CONN $AUTH \
  --table acorn_groups --target-dir /datalake/raw/acorn_groups -m 1 \
  $INC --merge-key acorn_group $NULLS

sqoop job --create imp_tariffs -- import --connect $CONN $AUTH \
  --table tariffs --target-dir /datalake/raw/tariffs -m 1 \
  $INC --merge-key tariff_id $NULLS

sqoop job --create imp_households -- import --connect $CONN $AUTH \
  --table households --target-dir /datalake/raw/households -m 1 \
  $INC --merge-key household_id $NULLS

sqoop job --create imp_meters -- import --connect $CONN $AUTH \
  --table meters --target-dir /datalake/raw/meters --split-by meter_num -m 2 \
  $INC --merge-key meter_id $NULLS

sqoop job --list

# ---------- ÉTAPE 5 : premier import COMPLET ----------
for j in imp_acorn_groups imp_tariffs imp_households imp_meters; do sqoop job --exec $j; done
hdfs dfs -ls /datalake/raw/meters          # on doit voir des fichiers part-m-0000N
hdfs dfs -cat /datalake/raw/meters/part-* | head

# ---------- ÉTAPE 6 : DÉMO incrémentale (à montrer à l'enseignant) ----------
# a) modifier 2 compteurs dans MySQL
mysql -u etl -petl_pwd energy_db -e "
  UPDATE meters SET status='maintenance' WHERE meter_id IN ('MAC000002','MAC000005');"
# b) relancer le job : SEUL ce qui a changé est importé, puis fusionné (merge-key)
sqoop job --exec imp_meters
# c) vérifier le résultat : 2 lignes sont passées à 'maintenance'
hdfs dfs -cat /datalake/raw/meters/part-* | grep maintenance
# (dans la sortie console Sqoop : "Retrieved 2 records." au lieu de 6)

# ---------- ÉTAPE 7 : EXPORT HDFS -> MySQL (energy_kpi_daily) ----------
# En vrai, le CSV vient de Spark (Mariem). Pour TESTER sans elle, fichier d'exemple :
cat > /tmp/kpi_sample.csv <<'EOF'
2013-06-01,Affluent,Std,1,12.5,12.5,0.0,99.5
2013-06-01,Affluent,ToU,1,10.2,10.2,1.1,98.0
2013-06-01,Comfortable,Std,1,9.8,9.8,0.0,99.0
EOF
hdfs dfs -mkdir -p /datalake/analytics/energy_kpi_daily_csv
hdfs dfs -put -f /tmp/kpi_sample.csv /datalake/analytics/energy_kpi_daily_csv/

sqoop export --connect $CONN $AUTH --table energy_kpi_daily \
  --columns "day,acorn_group,tariff_type,nb_households,total_kwh,avg_kwh_per_household,high_price_kwh,availability_rate" \
  --export-dir /datalake/analytics/energy_kpi_daily_csv \
  --input-fields-terminated-by ',' \
  --update-key day,acorn_group,tariff_type --update-mode allowinsert -m 1

mysql -u etl -petl_pwd energy_db -e "SELECT * FROM energy_kpi_daily;"
# Relancer l'export une 2e fois : pas de doublon (allowinsert = insère ou met à jour).

# ---------- Dépannage rapide ----------
# NoClassDefFoundError StringUtils  -> commons-lang-2.6.jar manquant dans sqoop/lib
# "split-by" refusé sur texte        -> utiliser meter_num ou -m 1
# Job bloqué sur un mot de passe     -> utiliser --password-file (pas -P)
# HDFS safe mode                      -> hdfs dfsadmin -safemode leave
# Erreur "target dir exists" sans merge -> ajouter --merge-key ou supprimer le dossier (hdfs dfs -rm -r)