# Réponses aux questions du professeur

Chaque réponse renvoie à ce qui la démontre en direct sur la VM.

## 1. Le sujet et l'objectif final

**Problématique.** Un réseau de compteurs intelligents produit trois familles de données très
différentes : des mesures de consommation en continu, des journaux techniques des passerelles,
et des données de référence (foyers, compteurs, régions, tarifs) dans une base relationnelle.
Comment les collecter de façon fiable dans un stockage distribué unique, puis les croiser pour
suivre la consommation et détecter les anomalies, en temps réel et en différé ?

**Objectif final.** Une plateforme de bout en bout qui permet à un gestionnaire de réseau de :

1. **voir la consommation en temps réel** (toutes les 5 minutes) et être **alerté** en quelques
   secondes : dépassement du seuil du tarif, hausse brutale, compteur muet ;
2. **analyser chaque jour** la consommation par foyer et par région, la comparer au profil habituel
   du foyer et au seuil tarifaire, repérer les pics et anomalies ;
3. **mesurer la qualité de la collecte** : taux de disponibilité des mesures (reçues / attendues),
   mesures invalides, erreurs et déconnexions des passerelles ;
4. **renvoyer les indicateurs vers la base de l'entreprise** (MySQL) pour les applications existantes.

**Méthodologie.** Chaque type de donnée est confié à l'outil conçu pour lui (Kafka, Flume, Sqoop),
les trois alimentent un lac HDFS à trois zones (brute, nettoyée, agrégée), Spark calcule,
Hive expose en SQL, Airflow orchestre, Superset restitue.

## 2. D'où viennent les données

| Données | Source | Ce que nous en avons fait |
|---|---|---|
| **Mesures de consommation** (Kafka) | **London Datastore** — *SmartMeter Energy Consumption Data in London Households*, projet *Low Carbon London* de UK Power Networks : 5 567 foyers londoniens, relevés toutes les 30 minutes de novembre 2011 à février 2014, ~167 millions de lignes. Lien : https://data.london.gov.uk/dataset/smartmeter-energy-use-data-in-london-households | Fichier « Partitioned LCL Data » (168 fichiers CSV). Sous-ensemble : **200 foyers** (160 au tarif standard `Std`, 40 au tarif dynamique `ToU`), **semaine du 1er au 7 janvier 2013**, **67 151 relevés** (`producer/prepare_dataset.py`). |
| **Logs des passerelles** (Flume) | Générés par `flume/generate_gateway_logs.py` à partir des mêmes relevés | Un vrai réseau ne publie pas ses logs ; le générateur rejoue les relevés réels et simule les incidents (déconnexions, erreurs, mesures invalides) avec des taux réalistes. |
| **Données de référence** (Sqoop) | Base MySQL `energy_db` créée pour le projet | Foyers, compteurs et type de tarif viennent du dataset ; les **régions** (le dataset ne donne pas d'adresse) et les **prix** sont attribués par nos soins (`data/seeds/`). |

Le dataset fournit l'identifiant du foyer (`LCLid`, ex. `MAC000002`), le tarif, l'horodatage et
la consommation en kWh par demi-heure. Nous en dérivons `meter_id` (`MTR000002`), commun aux trois sources.

## 3. Les versions des outils

| Outil | Version | Remarque |
|---|---|---|
| **Apache Kafka** | **4.2.2**, mode **KRaft** (sans ZooKeeper) | Java 17 |
| **Apache Flume** | **1.11.0** | dernière version publiée ; Java 8 |
| **Apache Sqoop** | **1.4.7** + MySQL Connector/J 8.4.0 | dernière version stable ; Java 8 |
| MySQL | 8.0 | base source et cible de Sqoop |
| Hadoop (HDFS, YARN) | 3.3.6 | pseudo-distribué, réplication 1 |
| Spark | 4.1.4 | Structured Streaming + batch ; Java 17 |
| Hive / Tez | 4.0.1 / 0.10.4 | métastore dans MySQL |
| Airflow | 3.3.2 | |
| Superset | 6.1.0 | connecté à HiveServer2 |
| Ubuntu / Java | 22.04 LTS / OpenJDK 8 et 17 | VM VirtualBox 14 Go, 8 vCPU |

**Preuve en direct :** `tests/versions.sh` lit chaque version dans les binaires installés
(pas dans la documentation) et l'enregistre dans `tests/results/`.

## 4. Les logs Flume

**Ce qu'ils contiennent.** Une ligne JSON par événement de passerelle, avec les mêmes identifiants
que les mesures Kafka. Exemple réel : `docs/exemples/gateway_logs_exemple.jsonl`.

| Type d'événement | Niveau | Signification | Volume sur 7 jours |
|---|---|---|---|
| `gateway_startup` | INFO | démarrage d'une passerelle | 200 |
| `measurement_received` | INFO | mesure bien reçue (porte le `reading_id` Kafka) | 66 484 |
| `consumption_alert` | WARN | mesure au-dessus du seuil du tarif | 101 |
| `invalid_measurement` | WARN | valeur nulle ou négative | 127 |
| `gateway_error` | ERROR | erreur technique (timeout, checksum…), mesure perdue | 197 |
| `connection_lost` / `connection_restored` | ERROR / INFO | coupure puis retour de la passerelle | 100 / 99 |

**Chemin.** Générateur → `/var/log/energy-gateway/gateway-generator.log` → agent Flume
(source **TAILDIR** → channel **file** → sink **HDFS**) → `/datalake/raw/meter_logs/dt=AAAA-MM-JJ/gateway.*.json`
(un fichier toutes les 60 s) → table Hive `raw_meter_logs` → job Spark quotidien
(`gateway_daily` : disponibilité, erreurs et déconnexions par compteur).

**Configuration :** `flume/energy_logs.conf`. **Preuves :** `tests/test_flume.sh` (livraison et
reprise après panne sans perte ni doublon) et `demo/show_outputs.sh flume`.

## 5. Chaque outil : sa sortie et son résultat

| Outil | Entrée | Sortie | Résultat mesuré |
|---|---|---|---|
| **Producteur Python** | CSV London Smart Meter | messages JSON dans `meter_readings` (clé `meter_id`) | 200 compteurs, 1 créneau de 30 min toutes les 5 s |
| **Kafka** | messages du producteur | topics `meter_readings` (3 partitions, 7 j) et `energy_alerts` | lu par 2 consommateurs Spark indépendants (offsets dans leurs checkpoints) ; audit sur la semaine complète **66 875 messages = 66 875 lignes archivées** |
| **Spark streaming (raw)** | `meter_readings` | `/datalake/raw/meter_readings` (JSON, par jour) | archivage exactement une fois, reprise sur checkpoint |
| **Spark streaming (KPI)** | `meter_readings` | `rt_energy_kpi_5min`, `rt_meter_kpi_5min`, `rt_energy_alerts` + topic `energy_alerts` | kWh, compteurs actifs, puissance par fenêtre de 5 min ; alertes seuil, hausse brutale, absence de données |
| **Flume** | fichiers de logs | `/datalake/raw/meter_logs/dt=…` | 7 types d'événements, aucune ligne perdue après arrêt de l'agent |
| **Sqoop import** | MySQL `energy_db` | `/datalake/raw/{regions,tariffs,households,meters}` | 6 régions, 2 tarifs, 200 foyers, 200 compteurs ; en incrémental, seules les 2 lignes modifiées sont relues |
| **Spark batch** | zone brute + référentiel | zones `curated` et `analytics` (Parquet) | 66 875 mesures nettoyées, 67 308 événements de logs, 611 anomalies (99 au-dessus du seuil, 512 pics inhabituels), 42 lignes de KPI (7 jours × 6 régions), disponibilité 99,52 % |
| **Hive** | fichiers HDFS | 17 tables externes (base `energy`) | requêtes SQL sans copier les données |
| **Sqoop export** | `/datalake/analytics/energy_kpi_daily_csv` | table MySQL `energy_kpi_daily` | une ligne par jour et par région, ré-export sans doublon (upsert) |
| **Airflow** | — | DAG `energy_daily_pipeline` | import → batch → Hive → export, avec reprise sur erreur |
| **Superset** | tables Hive | 2 tableaux de bord | voir §6 |

**Preuve en direct :** `demo/show_outputs.sh` affiche pour chaque outil l'emplacement de sa sortie,
le volume et des enregistrements réels.

## 6. Le tableau de bord (Superset)

Créés automatiquement par `superset/bootstrap_dashboards.py`, connectés à Hive :

**« Suivi énergétique en temps réel »** (rafraîchi toutes les 30 s)
- consommation du dernier créneau et compteurs actifs (chiffres + tendance) ;
- nombre d'alertes émises ;
- courbe de la consommation totale et moyenne par foyer, par fenêtre ;
- puissance estimée du réseau (kW) ;
- répartition des alertes par type et tableau des dernières alertes.

**« Analyse des consommations et anomalies »**
- consommation totale, taux de disponibilité des mesures, nombre d'anomalies ;
- consommation quotidienne par région (barres empilées) ;
- profil horaire moyen d'un foyer (pics du matin et du soir) ;
- qualité de collecte par jour (mesures invalides, erreurs, déconnexions — issues de Flume) ;
- foyers les plus éloignés de leur profil de référence, avec coût estimé ;
- liste des anomalies (seuil tarifaire et pics inhabituels).

Accès : http://localhost:8089 (admin / admin).

**Sans la VM :** `demo/dashboard_preview.html` présente les mêmes graphiques, générés à partir des
sorties réelles du pipeline (rejeu complet de la semaine : 167 alertes temps réel, 611 anomalies,
17 203 kWh, disponibilité 99,52 %). Il s'ouvre dans un navigateur sans rien lancer. Captures et
fichiers de résultats : `docs/preuves/`.

## 7. Autres points demandés

| Question | Réponse | Où le montrer |
|---|---|---|
| Résolution : Cloudera ou VM ? | VM VirtualBox Ubuntu 22.04, installation manuelle. Cloudera CDH/HDP n'est plus distribué gratuitement, ses images sont lourdes et anciennes (Kafka 2, Hive 3) | `docs/annexe_installation.md` §1 |
| Producteur / consommateur Kafka | producteur `confluent-kafka` (`acks=all`, idempotent) ; consommateurs Spark `raw_archiver` et `realtime_kpis` | `tests/test_kafka.sh`, démo étape 2 |
| Sqoop connecté à quel SQL ? | **MySQL 8.0**, base `energy_db`, JDBC `jdbc:mysql://localhost:3306/energy_db`, utilisateur `etl`, mot de passe dans HDFS (droits 400) | `tests/test_sqoop.sh` |
| Configuration Flume | agent `agent1` : TAILDIR → file → HDFS | `flume/energy_logs.conf` |
| Persistance des scénarios | scénario scripté rejouable (`demo/demo.sh`), résultats de tests conservés (`tests/results/`), et données persistantes : arrêt complet puis redémarrage, les volumes Kafka, HDFS et MySQL sont identiques | démo étape 9 |
| Tests de bon fonctionnement | `tests/run_all.sh` : versions + tests Kafka, Flume, Sqoop, chaîne complète, chaque test PASS/FAIL | `tests/results/AAAA-MM-JJ.log` |
