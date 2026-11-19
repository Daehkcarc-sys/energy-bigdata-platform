# Annexe d'installation — Plateforme Big Data de suivi énergétique

Livrable 3.3 · Amine Essid, Maryem Jawedi, Lina Mansour, Mariem Bouaziz · Novembre 2026

Cette annexe décrit l'installation complète de la plateforme sur une machine virtuelle unique,
outil par outil, puis les commandes de vérification. Toutes les étapes sont automatisées par les
scripts du dépôt `infra/vm/` ; les commandes essentielles sont reprises ici pour être comprises.

## 1. Choix de déploiement : VM manuelle plutôt que Cloudera

| Option | Pourquoi elle n'est pas retenue / retenue |
|---|---|
| Cloudera CDH / HDP (sandbox) | Distributions gratuites arrêtées (CDP exige une licence), images de 15 à 25 Go, versions anciennes (Kafka 2, Hive 3), boîte noire pour l'apprentissage |
| Docker Compose | Pratique mais masque l'installation, que l'énoncé demande de détailler |
| **VM Ubuntu + installation manuelle** | **Retenue** : versions récentes et compatibles entre elles, chaque fichier de configuration est écrit et expliqué, démonstration reproductible |

## 2. Machine virtuelle

| Élément | Valeur |
|---|---|
| Hyperviseur | Oracle VirtualBox 7.2 (hôte Windows 11, 31 Go de RAM) |
| Système | Ubuntu Server 22.04 LTS 64 bits |
| Ressources | 14 Go de RAM, 8 vCPU, disque dynamique de 60 Go |
| Réseau | NAT + redirection de ports (9870, 8088, 4040, 4041, 8080, 8089, 10002) pour ouvrir les interfaces web depuis l'hôte |

Création :
1. VirtualBox → Nouvelle → Ubuntu (64-bit), 14336 Mo, 8 CPU, VDI dynamique 60 Go.
2. Installer Ubuntu Server 22.04 (OpenSSH coché), utilisateur `bigdata`.
3. Configuration → Réseau → Avancé → Redirection de ports : `9870, 8088, 4040, 4041, 8080, 8089, 10002` (hôte = invité).
4. Facultatif : dossier partagé contenant les archives déjà téléchargées (`~/bigdata-downloads`).

Puis dans la VM :

```bash
sudo apt install -y git
git clone https://github.com/Daehkcarc-sys/energy-bigdata-platform.git ~/energy && cd ~/energy
```

## 3. Versions retenues et compatibilité

| Composant | Version | JDK | Pourquoi cette version |
|---|---|---|---|
| Hadoop (HDFS + YARN) | 3.3.6 | 8 | dernière 3.3, validée avec Hive 4.0.1 |
| **Apache Kafka** | **4.2.2** (mode KRaft) | 17 | Kafka 4 supprime ZooKeeper ; 4.2.2 = correctif stable de septembre 2026 |
| **Apache Flume** | **1.11.0** | 8 | dernière version publiée (projet dormant depuis 2024) |
| **Apache Sqoop** | **1.4.7** + MySQL Connector/J 8.4.0 | 8 | dernière version stable (projet retiré en 2021, fonctionne avec Hadoop 3) |
| MySQL | 8.0 | — | base source et cible de Sqoop, métastore Hive |
| Apache Spark | 4.1.4 (Scala 2.13) | 17 | lit Kafka nativement (`spark-sql-kafka-0-10`) |
| Apache Hive + Tez | 4.0.1 + 0.10.4 | 8 | 4.0.1 vise Hadoop 3.3.6 ; 4.1 exige Hadoop 3.4, 4.2 exige Java 21 |
| Apache Airflow | 3.3.2 | — | dernière version compatible Python 3.10 (Ubuntu 22.04) |
| Apache Superset | 6.1.0 | — | connexion Hive via PyHive |

Deux JDK cohabitent : Java 8 par défaut (Hadoop, Hive, Flume, Sqoop) ; Kafka et Spark forcent
Java 17 dans leurs propres scripts (`JAVA_HOME` explicite par service).

## 4. Étape 0 — prérequis

```bash
bash infra/vm/00_prerequisites.sh && source ~/.bashrc
```

Ce script installe OpenJDK 8 et 17, OpenSSH (Hadoop démarre ses démons par `ssh localhost`),
crée une clé SSH sans mot de passe, le dossier `/opt/bigdata`, un environnement Python
(`confluent-kafka`, `pandas`, `pyarrow`), puis télécharge toutes les archives Apache dans
`~/bigdata-downloads` (`infra/vm/download_all.sh`, reprise automatique et miroirs de secours).

## 5. Étape 1 — Hadoop 3.3.6 pseudo-distribué

```bash
bash infra/vm/01_hadoop.sh
```

Fichiers de configuration (`infra/vm/conf/hadoop/`) :

| Fichier | Paramètre clé | Valeur |
|---|---|---|
| core-site.xml | `fs.defaultFS` | `hdfs://localhost:9000` |
| hdfs-site.xml | `dfs.replication` | `1` (un seul DataNode) |
| yarn-site.xml | `yarn.nodemanager.resource.memory-mb` | `4096` (budget mémoire) |
| mapred-site.xml | `mapreduce.framework.name` | `yarn` (nécessaire à Sqoop) |

Vérification : `jps` affiche NameNode, DataNode, SecondaryNameNode, ResourceManager, NodeManager ;
interfaces http://localhost:9870 et http://localhost:8088.

## 6. Étape 2 — Apache Kafka 4.2.2 (KRaft)

```bash
bash infra/vm/02_kafka.sh
```

Commandes exécutées :

```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
bin/kafka-server-start.sh -daemon config/server.properties        # Java 17, tas 1 Go
kafka/create_topics.sh   # meter_readings (3 partitions, 7 j) et energy_alerts (1 partition, 30 j)
```

Modifications de `server.properties` : `log.dirs=/opt/bigdata/data/kafka-logs` (hors de `/tmp`,
effacé au redémarrage) et `auto.create.topics.enable=false`.

**Producteur** : `producer/meter_producer.py` (bibliothèque `confluent-kafka`, `acks=all`,
idempotence activée, clé = `meter_id`). **Consommateurs** : deux jobs Spark Structured Streaming
indépendants — `raw_archiver` (archivage HDFS) et `realtime_kpis` (indicateurs et alertes). Spark ne
valide pas ses offsets dans un groupe Kafka : il les conserve dans son répertoire de checkpoint, ce qui
garantit l'écriture exactement une fois après un redémarrage.

Vérification : `tests/run_all.sh kafka`.

## 7. Étape 3 — Apache Spark 4.1.4

```bash
bash infra/vm/03_spark.sh
```

`spark-env.sh` fixe Java 17 et Python ; `spark-defaults.conf` transmet Java 17 aux conteneurs YARN
(le NodeManager tourne en Java 8). Le connecteur Kafka est téléchargé une fois à l'installation.
Le script crée l'arborescence du lac : `/datalake/{raw,curated,analytics}`.

## 8. Étape 5 — MySQL 8.0

```bash
bash infra/vm/05_mysql.sh
```

Crée la base `energy_db` (`mysql/schema.sql`), l'utilisateur `etl` utilisé par Sqoop, la base du
métastore Hive, puis charge les données de référence (`mysql/load_seeds.sql`).

| Table | Rôle | Particularité |
|---|---|---|
| regions, tariffs, households, meters | données de référence (import Sqoop) | colonne `updated_at … ON UPDATE CURRENT_TIMESTAMP` pour l'import incrémental |
| energy_kpi_daily | indicateurs quotidiens (export Sqoop) | clé primaire `(day, region_id)` pour l'upsert |

## 9. Étape 6 — Apache Flume 1.11.0

```bash
bash infra/vm/06_flume.sh
flume/flume_ctl.sh start
```

Correctif appliqué : suppression de `lib/guava-11.0.2.jar` (conflit avec la Guava 27 de Hadoop 3,
erreur `NoSuchMethodError` au démarrage du sink HDFS).

Configuration de l'agent `agent1` (`flume/energy_logs.conf`) :

| Élément | Type | Paramètres |
|---|---|---|
| Source `src1` | TAILDIR | suit `/var/log/energy-gateway/gateway.*\.log`, position dans `taildir_position.json`, intercepteurs `timestamp` et `host` |
| Channel `ch1` | file | `checkpointDir` et `dataDirs` sur disque, capacité 1 000 000 événements |
| Sink `hdfs1` | hdfs | `/datalake/raw/meter_logs/dt=%Y-%m-%d`, nouveau fichier toutes les 60 s ou 128 Mo, fichiers en cours préfixés par `_` |

Pourquoi TAILDIR plutôt que spooldir : spooldir exige des fichiers fermés ; TAILDIR suit un fichier
qui grandit et reprend à la bonne position après un redémarrage. Associé au channel `file`,
aucune ligne n'est perdue si l'agent ou HDFS s'arrête (testé par `tests/test_flume.sh`).

Les journaux sont produits par `flume/generate_gateway_logs.py` (7 types d'événements JSON,
mêmes identifiants que Kafka).

## 10. Étape 7 — Apache Sqoop 1.4.7

```bash
bash infra/vm/07_sqoop.sh
```

Correctifs pour Hadoop 3 : ajout de `commons-lang-2.6.jar` (sinon `NoClassDefFoundError:
org/apache/commons/lang/StringUtils`) et du pilote `mysql-connector-j-8.4.0.jar`.
Le mot de passe MySQL est stocké dans HDFS (`/user/etl/.mysql.pwd`, droits 400) pour
qu'Airflow lance Sqoop sans saisie interactive.

**Connexion** : `jdbc:mysql://localhost:3306/energy_db`, utilisateur `etl`.

Jobs enregistrés (`sqoop/sqoop_jobs.sh create`) :

```bash
sqoop job --create imp_meters -- import \
  --connect jdbc:mysql://localhost:3306/energy_db --username etl \
  --password-file /user/etl/.mysql.pwd --table meters \
  --target-dir /datalake/raw/meters --split-by meter_num -m 2 \
  --incremental lastmodified --check-column updated_at --merge-key meter_num
```

Export des indicateurs (HDFS → MySQL) :

```bash
sqoop export --connect jdbc:mysql://localhost:3306/energy_db --username etl \
  --password-file /user/etl/.mysql.pwd --table energy_kpi_daily \
  --export-dir /datalake/analytics/energy_kpi_daily_csv --input-fields-terminated-by ',' \
  --update-key day,region_id --update-mode allowinsert
```

## 11. Étape 8 — Apache Hive 4.0.1 + Tez 0.10.4

```bash
bash infra/vm/08_hive.sh
```

- Métastore dans MySQL (`hive_metastore`), initialisé par `schematool -dbType mysql -initSchema`.
- Moteur Tez : `share/tez.tar.gz` déposé dans HDFS (`/apps/tez`), conteneurs de 1 Go.
- Correctif : Guava de Hive remplacée par celle de Hadoop.
- Services : métastore (port 9083) puis HiveServer2 (port 10000, interface 10002).
- Tables externes (`hive/0*.sql`) sur les trois zones ; `hive/hive_ctl.sh repair` déclare les
  nouvelles partitions (`MSCK REPAIR TABLE … SYNC PARTITIONS`).

## 12. Étapes 9 et 10 — Airflow 3.3.2 et Superset 6.1.0

```bash
bash infra/vm/09_airflow.sh && airflow/airflow_ctl.sh start      # http://localhost:8080
bash infra/vm/10_superset.sh                                       # http://localhost:8089 (admin/admin)
```

DAG `energy_daily_pipeline` : `sqoop_import` (4 tables) → `spark_batch_daily` → `hive_msck_repair`
→ `sqoop_export_energy_kpi_daily`. Superset se connecte à HiveServer2 (`hive://localhost:10000/energy`)
et le script `superset/bootstrap_dashboards.py` crée les deux tableaux de bord.

## 13. Exploitation

| Action | Commande |
|---|---|
| Démarrer tout | `./platform.sh start` (ou `start core` : HDFS, YARN, MySQL, Kafka) |
| État et interfaces web | `./platform.sh status` |
| Chaîne temps réel | `infra/vm/run_streaming.sh start` puis `run_streaming.sh producer` |
| Logs Flume | `flume/flume_ctl.sh generator --slot-seconds 5` |
| Démonstration guidée | `demo/demo.sh` |
| Tests et versions | `tests/run_all.sh` (rapport dans `tests/results/AAAA-MM-JJ.log`) |
| Arrêter tout | `./platform.sh stop` |

## 14. Budget mémoire (14 Go)

| Composant | Mémoire |
|---|---|
| Ubuntu | 1,5 Go |
| HDFS (NameNode + DataNode) | 1,5 Go |
| YARN (ResourceManager + conteneurs) | 4,5 Go |
| Kafka | 1 Go |
| MySQL | 0,5 Go |
| Hive (métastore + HiveServer2) | 2 Go |
| Flume | 0,5 Go |
| Airflow + Superset | 2 Go |
| **Total** | **13,5 Go** — Spark streaming en `local[2]`, hors YARN |

## 15. Problèmes rencontrés et solutions

| Problème | Symptôme | Solution |
|---|---|---|
| Guava de Flume / Hive vs Hadoop 3 | `NoSuchMethodError … Preconditions.checkArgument` | retirer l'ancienne Guava de `lib/` |
| Sqoop 1.4.7 sur Hadoop 3 | `NoClassDefFoundError: org/apache/commons/lang/StringUtils` | ajouter `commons-lang-2.6.jar` |
| Mot de passe Sqoop dans un fichier | échec d'authentification | fichier écrit sans retour à la ligne final (`printf '%s'`) |
| Deux JDK | service lancé avec le mauvais Java | `JAVA_HOME` fixé dans chaque script de service |
| Spark 4 en mode ANSI | `DIVIDE_BY_ZERO` (foyer à consommation nulle) | `try_divide` dans le job batch |
| Seuil d'alerte trop bas sur données réelles | 2,5 alertes par créneau | seuils réglés sur le 99,9e percentile (3,0 / 3,5 kWh) |
| HDFS en safe mode après arrêt brutal | écritures refusées | `hdfs dfsadmin -safemode leave` après vérification |
| Port 8088 déjà pris par YARN | Superset ne démarre pas | Superset sur le port 8089 |
