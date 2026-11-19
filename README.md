# Plateforme Big Data de suivi énergétique

Projet Big Data — Amine Essid, Maryem Jawedi, Lina Mansour, Mariem Bouaziz.
Spécification : `Cahier_des_charges_Big_Data_Energie.docx`.

## Arborescence

| Dossier | Contenu | Responsable |
|---|---|---|
| `infra/vm/` | Installation de la VM de référence : Java 8+17, Hadoop 3.3.6, Kafka 4.2.2, Spark 4.1.4, lac HDFS | Amine (coord.) |
| `kafka/` | Création des topics `meter_readings` et `energy_alerts` | Amine |
| `producer/` | Préparation du dataset London Smart Meter, producteur Kafka, injection de mesure de test | Amine |
| `spark/` | Flux 1 `raw_archiver.py` (Kafka → HDFS raw), Flux 4 `realtime_kpis.py` (KPI 5 min + alertes) | Amine |
| `tools/` | `audit_counts.py` : contrôle messages Kafka = lignes HDFS | Amine |
| `hive/realtime_tables.sql` | Tables Hive externes sur les sorties temps réel | Amine → Lina / Mariem |
| `docs/contrat_donnees_kafka.md` | **Contrat de données** : identifiants, JSON des messages, sorties HDFS | toute l'équipe |
| `data/` | Sous-ensemble rejoué + `seeds/` (CSV pour les tables MySQL) | Amine → Lina |
| `dev/` | Environnement de test local Docker (Kafka + Spark), hors démo | Amine |
| `flume/` | `generate_gateway_logs.py` : logs JSON des passerelles (7 types d'événements, même rythme que le producteur Kafka) ; config de l'agent à venir | Maryem |
| *(à venir)* `sqoop/`, `airflow/`, `superset/`, `spark/batch/` | | Lina, Mariem |

## 1. Installer la VM de référence (Ubuntu 22.04, 14 Go, 8 vCPU)

```bash
git clone <repo> ~/energy && cd ~/energy
bash infra/vm/00_prerequisites.sh && source ~/.bashrc
bash infra/vm/01_hadoop.sh      # HDFS :9870, YARN :8088
bash infra/vm/02_kafka.sh       # KRaft, topics créés
bash infra/vm/03_spark.sh       # + arborescence /datalake
```

Java 8 est le JDK par défaut (Hadoop, Hive, Flume, Sqoop). Kafka et Spark forcent Java 17
eux-mêmes (`kafka_ctl.sh`, `spark-env.sh`, `spark-defaults.conf` pour les conteneurs YARN).
Chacun installe ensuite son outil sur cette base.

## 2. Données

```bash
# Données réelles : "Partitioned LCL Data" du London Datastore
# https://data.london.gov.uk/dataset/smartmeter-energy-use-data-in-london-households
# dézipper dans data/raw/lcl/ (non versionné). Les foyers ToU sont dans les fichiers 135 à 167.
python3 producer/prepare_dataset.py data/raw/lcl/LCL-June2015v2_{0..7}.csv data/raw/lcl/LCL-June2015v2_{135,136}.csv \
    --households 200 --tou-households 40 --start 2013-01-01 --days 7
# Ou données synthétiques (développement)
python3 producer/prepare_dataset.py --synthetic --households 200 --days 7
```

Sorties : `data/meter_readings_subset.csv` et `data/seeds/{households,meters,regions,tariffs}.csv`.

## 3. Lancer la chaîne temps réel (VM)

```bash
infra/vm/run_streaming.sh start          # Flux 1 + Flux 4 (Spark local[2])
infra/vm/run_streaming.sh producer       # rejoue 1 créneau de 30 min toutes les 5 s
tail -f /opt/bigdata/data/logs/energy-realtime-kpis.log   # KPI 5 min en console
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic energy_alerts
infra/vm/run_streaming.sh stop
```

## 4. Scénario de démonstration (ma partie, §14 du cahier des charges)

| Étape | Commande | Ce qu'on montre |
|---|---|---|
| Kafka → HDFS | `run_streaming.sh producer --max-slots 40` puis `python3 tools/audit_counts.py` | `OK: no message lost` ; `hdfs dfs -ls /datalake/raw/meter_readings` |
| Indicateurs 5 min | log de `energy-realtime-kpis` (console) | total kWh, compteurs actifs, puissance estimée |
| Alerte seuil / hausse | `python3 producer/send_test_reading.py --meter-id MTR000002 --household-id MAC000002 --kwh 4.5` | `THRESHOLD_EXCEEDED` + `SUDDEN_SPIKE` dans `energy_alerts` |
| Alerte absence | `run_streaming.sh producer --silence-meter MTR000003 --silence-at-slot 10` | `NO_DATA` ~2 min après |
| Tolérance aux pannes | `run_streaming.sh stop`, producteur continue, `run_streaming.sh start` | reprise depuis le checkpoint ; l'audit reste `OK` |
| Consommateurs indépendants | interfaces Spark :4040 et :4041 (onglet Structured Streaming) | deux jobs lisent le même topic, chacun avec ses offsets dans son checkpoint HDFS |

Notes :
- Le temps est compressé : avec `--slot-seconds 5`, une journée (48 créneaux) dure 4 minutes.
  Les fenêtres de 5 minutes portent sur `event_ts` (heure d'émission), `original_ts` garde l'heure réelle.
- Une fenêtre de 5 min est écrite en Parquet quand elle est close + 1 min de watermark ; la console
  (`--console`) montre la fenêtre en cours toutes les 30 s.
- Seuils d'alerte (a) : colonne `max_kwh_per_interval` de `tariffs` (import Sqoop dans
  `/datalake/raw/tariffs` s'il existe, sinon copie de `data/seeds/tariffs.csv`), 3 kWh par défaut (Std 3,0 / ToU 3,5 kWh par demi-heure ≈ 99,9e percentile des relevés réels).

## 5. Développement local (Windows + Docker Desktop)

```powershell
docker compose -f dev/docker-compose.yml up -d kafka
docker exec energy-kafka bash /project-kafka/create_topics.sh localhost:9092
pip install -r producer/requirements.txt
python producer/meter_producer.py --slot-seconds 2
# Spark (dans le conteneur, HDFS remplacé par file:///data -> dev/_data)
docker compose -f dev/docker-compose.yml run --rm spark /project/spark/raw_archiver.py --bootstrap kafka:29092 --base file:///data
docker compose -f dev/docker-compose.yml run --rm spark /project/spark/realtime_kpis.py --bootstrap kafka:29092 --base file:///data --tariffs-path /project/data/seeds/tariffs.csv --console
python tools/audit_counts.py --local-dir dev/_data/datalake/raw/meter_readings
```

## Points de jonction (à valider au point hebdo)

- **→ Mariem** : schéma JSON des mesures et colonnes des tables temps réel (`docs/contrat_donnees_kafka.md`, `hive/realtime_tables.sql`).
  Le dédoublonnage en zone curated se fait sur `reading_id`.
- **→ Lina** : `data/seeds/*.csv` pour créer et remplir `households`, `meters` (`meter_num` = colonne `--split-by`), `regions`, `tariffs`.
  Garder l'ordre des colonnes de `tariffs` (le job d'alertes lit l'import Sqoop sans en-tête).
- **← Maryem** : les logs Flume doivent utiliser les mêmes `household_id` (`MAC…`) et `meter_id` (`MTR…`) — liste dans `data/seeds/meters.csv`.
