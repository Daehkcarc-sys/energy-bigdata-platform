# Démonstration sans la VM (PC Windows + Docker Desktop)

## Lancer

```powershell
powershell -ExecutionPolicy Bypass -File dev\demo_local.ps1 -Reset
```

Une fenêtre Windows Terminal « energie » s'ouvre avec 8 onglets, puis le navigateur
(tableau de bord hors ligne, interfaces Spark). Arrêt : `dev\demo_local.ps1 -Stop`.
Le producteur démarre 60 s après le lancement (le temps que Spark démarre).

| Onglet | Ce qu'il montre | Question du professeur |
|---|---|---|
| 1 Spark raw | Flux 1 : archivage Kafka → zone brute (déclenchement toutes les 10 s) | consommateur Kafka |
| 2 Spark KPI + alertes | Flux 4 : tableaux d'indicateurs par fenêtre, lignes `[batch n] x THRESHOLD_EXCEEDED` | résultat de Spark |
| 3 Producteur Kafka | un créneau de 30 min toutes les 3 s, 200 compteurs ; pic injecté sur MTR000146 au créneau 40, MTR000003 rendu muet au créneau 30 | producteur Kafka, données London Smart Meter |
| 4 Consommateur meter_readings | messages JSON en direct, avec clé et partition | format des messages, partitions |
| 5 Alertes energy_alerts | alertes JSON en direct | sortie du traitement temps réel |
| 6 Logs passerelles | générateur des logs que Flume collecte (7 types d'événements) | les logs Flume |
| 7 MySQL energy_db | `SELECT * FROM meters LIMIT 5; SHOW TABLES;` | Sqoop connecté à quel SQL |
| 8 Contrôle | audit, `kafka-topics.sh --version`, injection d'une mesure de 4,5 kWh | versions, tests |

Navigateur : `demo/dashboard_preview.html` (deux onglets = les deux tableaux de bord Superset),
http://localhost:4040 et http://localhost:4041 (onglet **Structured Streaming** : débit, lots, offsets).

## Ce qui tourne ici et ce qui demande la plateforme complète

| Composant | Sur le PC (Docker) | Plateforme complète (VM ou conteneur `dev/platform`) |
|---|---|---|
| Kafka 4.2.2 KRaft, producteur, consommateurs | **en direct** | idem |
| Spark 4.1.4 streaming (Flux 1 et 4) | **en direct** (zone brute = dossier local) | sur HDFS |
| Spark batch quotidien | résultats réels déjà calculés (`docs/preuves/`) | via Airflow |
| MySQL 8 `energy_db` | **en direct** (tables de référence) | + `energy_kpi_daily` rempli par Sqoop |
| Flume 1.11.0 | générateur de logs en direct ; configuration `flume/energy_logs.conf` | agent TAILDIR → HDFS en direct |
| Sqoop 1.4.7 | jobs dans `sqoop/sqoop_jobs.sh`, tests dans `tests/test_sqoop.sh` | import / export en direct |
| Hive, Airflow, Superset | DDL, DAG et tableaux de bord dans le dépôt ; aperçu `dashboard_preview.html` | en direct |

À dire honnêtement si la question vient : « la plateforme complète tourne sur une VM Ubuntu ;
aujourd'hui nous montrons la chaîne temps réel en conteneurs Docker et les résultats réels du
traitement par lots ; Flume, Sqoop et Hive sont installés et testés par les scripts du dépôt. »
Ne l'affirmer que lorsque `tests/run_all.sh` a effectivement tourné sur la plateforme complète.

## Preuves déjà produites (`docs/preuves/`)

| Fichier | Contenu |
|---|---|
| `audit_kafka_hdfs.txt` | rejeu de la semaine complète : 66 875 messages Kafka = 66 875 lignes archivées |
| `energy_kpi_daily.csv` | 42 lignes (7 jours × 6 régions) : kWh, pic, disponibilité, mesures invalides, erreurs, déconnexions |
| `alertes_temps_reel.csv` | 167 alertes (99 seuil dépassé, 66 hausses brutales, 2 absences de données) |
| `anomalies.csv` | 611 anomalies du traitement par lots |
| `dashboard_temps_reel.png`, `dashboard_analyse.png` | captures des deux tableaux de bord |

Regénérer l'aperçu après un nouveau rejeu : `python tools/build_dashboard_preview.py`.

## Moments forts à montrer (5 minutes)

1. **Onglet 3 puis 4** : le producteur envoie, le consommateur reçoit (clé = compteur, 3 partitions).
2. **Onglet 2** : un tableau d'indicateurs toutes les 15 s.
3. **Onglet 8** : `python producer/send_test_reading.py --meter-id MTR000002 --household-id MAC000002 --kwh 4.5`,
   puis **onglet 5** : les alertes `THRESHOLD_EXCEEDED` et `SUDDEN_SPIKE` arrivent en moins de 30 s (mesuré : 25 s).
4. **Tolérance aux pannes** : fermer l'onglet 1 (Ctrl+C), attendre 30 s, relancer la même commande
   (flèche haut), puis `python tools/audit_counts.py --local-dir dev/_data/datalake/raw/meter_readings`
   à la fin : `OK: no message lost, no duplicate`.
5. **Navigateur** : le tableau de bord, onglet « Analyse » (profil horaire, régions, qualité Flume).
