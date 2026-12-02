# Plateforme Big Data de suivi énergétique en temps réel

Kafka · Flume · Sqoop · HDFS · Spark · Hive · Airflow · Superset

Projet Big Data — **Amine Essid, Maryem Jawedi, Lina Mansour, Mariem Bouaziz** — 3e année, 2026.
Spécification : `Cahier_des_charges_Big_Data_Energie.docx`.

## Problématique

Comment collecter de façon fiable les mesures des compteurs intelligents (temps réel), les journaux
techniques des passerelles et les données de référence (foyers, compteurs, régions, tarifs) dans un
stockage distribué unique, puis les croiser pour suivre la consommation, détecter les anomalies et
produire des indicateurs en temps réel et en différé ?

Chaque type de donnée est confié à l'outil conçu pour lui ; les trois alimentent un lac HDFS à trois
zones (brute, nettoyée, agrégée) :

| Flux | Source | Outil | Destination |
|---|---|---|---|
| 1 | Mesures des compteurs (London Smart Meter) | **Kafka** → Spark | `/datalake/raw/meter_readings` |
| 2 | Logs des passerelles | **Flume** (TAILDIR → file → HDFS) | `/datalake/raw/meter_logs` |
| 3 | Base relationnelle MySQL `energy_db` | **Sqoop** import / export | `/datalake/raw/{regions,tariffs,households,meters}` ↔ `energy_kpi_daily` |
| 4 | Topic `meter_readings` | Spark Structured Streaming | indicateurs 5 min + topic `energy_alerts` |

Puis : Spark batch quotidien → Hive (tables externes) → Superset ; Airflow orchestre
`sqoop import → spark batch → hive msck → sqoop export`.

## Organisation de l'équipe (cahier des charges §15)

| Membre | Partie technique | Recherche et présentation | Livrables dans le dépôt |
|---|---|---|---|
| **Amine Essid** | Kafka (KRaft), producteur Python de mesures, Spark Structured Streaming, alertes énergétiques | Chap. 4 (Kafka), cas Uber (7.2) | Flux 1 et 4 : `kafka/`, `producer/`, `spark/*.py`, `tools/audit_counts.py` |
| **Maryem Jawedi** | Flume, générateur de logs techniques des passerelles | Chap. 5 (Flume), cas SFR (7.1) | Flux 2 : `flume/` (agent `energy_logs.conf`, générateur) |
| **Lina Mansour** | MySQL, Sqoop import incrémental et export vers `energy_kpi_daily`, tables Hive | Chap. 6 (Sqoop), cas Apollo Group / Coupons.com (7.3) | Flux 3 : `mysql/`, `sqoop/`, `hive/` |
| **Mariem Bouaziz** | Spark batch, DAG Airflow, tableaux de bord Superset | Chap. 2 et 3 (Big Data, écosystème Hadoop) | `spark/batch/`, `airflow/`, `superset/` |

| Tâche commune | Coordination | Dans le dépôt |
|---|---|---|
| Installation de la VM de référence (Hadoop, HDFS, YARN, Java 8 et 17) | Amine Essid | `infra/vm/00` à `03`, `env.sh`, `install_all.sh` ; chacun ajoute le script de son outil |
| Présentation PowerPoint (livrable 3.1) | Mariem Bouaziz | `docs/*.pptx` |
| Annexe d'installation (livrable 3.3) | Lina Mansour | `docs/annexe_installation.md`, `docs/Annexe_installation.docx` |
| Répétition de la démonstration sur une VM réinstallée (livrable 3.2) | Maryem Jawedi | `demo/`, `tests/`, `docs/demo_sans_vm.md` |

Points de jonction (contrat de données : `docs/contrat_donnees_kafka.md`) : schéma JSON des mesures
(Amine → Mariem), identifiants `household_id` / `meter_id` dans les logs (Maryem → Amine), schéma de
`energy_kpi_daily` (Lina → Mariem), ordre des tâches du DAG (Mariem, Lina).

## Arborescence

| Dossier / fichier | Contenu | Responsable |
|---|---|---|
| `infra/vm/` | Installation de la VM, un script par outil (`00` prérequis … `10` Superset), `install_all.sh`, `download_all.sh` | Amine (coord.) + chaque membre pour son outil |
| `kafka/` | Création des topics `meter_readings` (3 partitions) et `energy_alerts` | Amine |
| `producer/` | Préparation du dataset, producteur Kafka, injection d'une mesure de test | Amine |
| `spark/raw_archiver.py`, `spark/realtime_kpis.py` | Flux 1 (Kafka → zone brute) et Flux 4 (KPI par fenêtre + alertes) | Amine |
| `flume/` | Agent `energy_logs.conf`, `flume_ctl.sh`, générateur de logs (7 types d'événements) | Maryem |
| `mysql/` | Schéma `energy_db`, chargement des données de référence, mise à jour de démonstration | Lina |
| `sqoop/` | Jobs d'import incrémental enregistrés et export `energy_kpi_daily` | Lina |
| `hive/` | Tables externes des zones brute, temps réel, nettoyée et agrégée ; `hive_ctl.sh` | Lina |
| `spark/batch/` | Traitement quotidien : nettoyage, logs, jointures, KPI, anomalies, disponibilité | Mariem |
| `airflow/` | DAG `energy_daily_pipeline`, `airflow_ctl.sh` | Mariem |
| `superset/` | Configuration, création des deux tableaux de bord par l'API | Mariem |
| `tests/` | Versions + tests Kafka, Flume, Sqoop, chaîne complète (résultats dans `tests/results/`) | chacun pour son outil |
| `demo/` | Démonstration guidée `demo.sh`, sorties par outil `show_outputs.sh`, tableau de bord hors ligne | Maryem (coord.) |
| `dev/` | Exécution sans VM : Docker (Kafka, Spark, MySQL), lanceur `demo_local.ps1`, conteneur plateforme | commun |
| `data/` | Sous-ensemble rejoué (200 foyers, 1–7 janvier 2013) et `seeds/` pour MySQL | commun |
| `docs/` | Contrat de données, annexe d'installation, réponses aux questions, preuves, présentation, dossier de soutenance | commun |
| `platform.sh` | Démarrer / arrêter / état de toute la plateforme | commun |

## Versions

Hadoop 3.3.6 · **Kafka 4.2.2 (KRaft)** · **Flume 1.11.0** · **Sqoop 1.4.7** + MySQL 8.0 (Connector/J 8.4.0) ·
Spark 4.1.4 · Hive 4.0.1 + Tez 0.10.4 · Airflow 3.3.2 · Superset 6.1.0 · Ubuntu 22.04, OpenJDK 8 et 17.
Justifications : `docs/annexe_installation.md` §3. Lecture depuis les binaires : `tests/versions.sh`.

## Données

**London Datastore — SmartMeter Energy Consumption Data in London Households** (projet Low Carbon
London) : https://data.london.gov.uk/dataset/smartmeter-energy-use-data-in-london-households

```bash
# "Partitioned LCL Data" dézippé dans data/raw/lcl/ (non versionné) ; foyers ToU dans les fichiers 135 à 167
python3 producer/prepare_dataset.py data/raw/lcl/LCL-June2015v2_{0..7}.csv data/raw/lcl/LCL-June2015v2_{135,136}.csv \
    --households 200 --tou-households 40 --start 2013-01-01 --days 7
```

Sorties : `data/meter_readings_subset.csv` (67 151 relevés) et `data/seeds/*.csv` (tables MySQL).

## Installation (VM Ubuntu 22.04, 14 Go, 8 vCPU)

```bash
git clone https://github.com/Daehkcarc-sys/energy-bigdata-platform.git ~/energy && cd ~/energy
bash infra/vm/install_all.sh          # 00 prérequis → 10 Superset, un journal par étape
./platform.sh status                  # services et interfaces web
```

Détail outil par outil : `docs/annexe_installation.md` (version Word : `docs/Annexe_installation.docx`).

| Interface | Adresse |
|---|---|
| HDFS | http://localhost:9870 |
| YARN | http://localhost:8088 |
| Spark (streaming) | http://localhost:4040 et :4041 |
| Airflow | http://localhost:8080 |
| Superset (admin / admin) | http://localhost:8089 |
| HiveServer2 | http://localhost:10002 |

## Exécution

```bash
./platform.sh start                   # HDFS, YARN, MySQL, Kafka, Hive, Flume, Airflow, Superset
infra/vm/run_streaming.sh start       # Flux 1 et 4 (Spark)
infra/vm/run_streaming.sh producer    # rejeu des mesures dans Kafka
flume/flume_ctl.sh generator          # logs des passerelles collectés par Flume
airflow/airflow_ctl.sh run            # sqoop import → spark batch → hive → sqoop export
demo/demo.sh                          # démonstration guidée (§14 du cahier des charges)
tests/run_all.sh                      # versions + tests de chaque outil
./platform.sh stop
```

Sans VM (Windows + Docker Desktop) : `powershell -ExecutionPolicy Bypass -File dev\demo_local.ps1 -Reset`
ouvre Kafka, Spark, MySQL et le générateur de logs dans des onglets séparés, ainsi que le tableau de
bord hors ligne `demo/dashboard_preview.html`. Voir `docs/demo_sans_vm.md`.

## Résultats (rejeu complet de la semaine)

| Mesure | Valeur |
|---|---|
| Messages Kafka = lignes archivées | 66 875 = 66 875 (aucune perte, aucun doublon) |
| Événements de logs des passerelles | 67 308 (7 types) |
| Alertes temps réel | 167 (99 seuil dépassé, 66 hausses brutales, 2 absences de données) |
| Anomalies (traitement par lots) | 611 |
| Consommation totale / disponibilité des mesures | 17 203 kWh / 99,52 % |

Fichiers et captures : `docs/preuves/`. Réponses aux questions du professeur :
`docs/reponses_questions_professeur.md`.

## Livrables

| Livrable | Fichier |
|---|---|
| Rapport de recherche (cahier des charges) | `Cahier_des_charges_Big_Data_Energie.docx` |
| 3.1 Présentation | `docs/Presentation_Big_Data_Energie.pptx`, `docs/Plateforme Big Data de suivi énergétique en temps.pptx` |
| 3.2 Démonstration | `demo/demo.sh`, `dev/demo_local.ps1`, `tests/run_all.sh` |
| 3.3 Annexe d'installation | `docs/Annexe_installation.docx` |
| Dossier de soutenance | `docs/Dossier de soutenance — Plateforme Big Data de suivi énergétique.pdf` |
