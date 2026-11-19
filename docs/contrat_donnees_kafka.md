# Contrat de données — topics Kafka (Amine Essid)

Ce document fixe le format des messages Kafka. Il sert de point de jonction avec :

- **Mariem** (Spark batch / Hive / Superset) : schéma JSON des mesures et des sorties temps réel ;
- **Maryem** (Flume) : convention des identifiants `household_id` / `meter_id` dans les logs ;
- **Lina** (MySQL / Sqoop) : mêmes identifiants dans `households` et `meters`, colonnes de seuil dans `tariffs`.

Toute modification se décide ensemble au point hebdomadaire.

## 1. Convention des identifiants

| Champ | Format | Exemple | Origine |
|---|---|---|---|
| `household_id` | `MAC` + 6 chiffres | `MAC000002` | colonne `LCLid` du dataset London Smart Meter |
| `meter_id` | `MTR` + 6 chiffres (mêmes chiffres que le foyer) | `MTR000002` | dérivé : 1 compteur par foyer |
| `meter_num` | entier | `2` | partie numérique — colonne `--split-by` de Sqoop |
| `tariff_type` | `Std` ou `ToU` | `Std` | colonne `stdorToU` du dataset |
| `region_id` | entier 1..6 | `3` | attribué de façon déterministe : `(meter_num % 6) + 1` |

Le script `producer/prepare_dataset.py` génère `data/seeds/households.csv`, `meters.csv`,
`regions.csv` et `tariffs.csv` avec exactement ces identifiants : Lina peut les charger
directement dans MySQL (`LOAD DATA` ou script d'insertion).

## 2. Topic `meter_readings`

- 3 partitions, facteur de réplication 1 (VM mono-nœud), rétention 7 jours.
- **Clé** : `meter_id` (toutes les mesures d'un compteur vont dans la même partition → ordre garanti par compteur).
- **Valeur** : JSON UTF-8, une mesure par message.

```json
{
  "reading_id": "MTR000002|2013-01-01T00:30:00",
  "meter_id": "MTR000002",
  "household_id": "MAC000002",
  "tariff_type": "Std",
  "original_ts": "2013-01-01T00:30:00",
  "event_ts": "2026-11-18T10:15:02.123Z",
  "consumption_kwh": 0.219,
  "interval_minutes": 30,
  "source": "london_smart_meter"
}
```

| Champ | Type | Obligatoire | Description |
|---|---|---|---|
| `reading_id` | string | oui | `meter_id` + `|` + `original_ts` : clé de dédoublonnage pour la zone curated |
| `meter_id` | string | oui | voir §1 |
| `household_id` | string | oui | voir §1 |
| `tariff_type` | string | oui | `Std` / `ToU` |
| `original_ts` | string ISO-8601, sans fuseau (heure de Londres) | oui | horodatage d'origine du relevé (2011–2014) |
| `event_ts` | string ISO-8601 UTC (`Z`) | oui | horodatage d'émission ; **c'est lui qu'utilisent les fenêtres Spark** |
| `consumption_kwh` | double ou `null` | oui | énergie consommée pendant l'intervalle ; `null` = mesure invalide (envoyée seulement avec `--send-invalid`) |
| `interval_minutes` | int | oui | 30 pour London Smart Meter |
| `source` | string | oui | `london_smart_meter`, `synthetic` ou `manual_test` |

Puissance moyenne estimée sur l'intervalle : `consumption_kwh * 60 / interval_minutes` (kW).

## 3. Topic `energy_alerts`

- 1 partition, clé `meter_id`, valeur JSON produite par `spark/realtime_kpis.py`.

```json
{
  "alert_id": "MTR000002|SUDDEN_SPIKE|2026-11-18T10:15:02.123Z",
  "alert_type": "SUDDEN_SPIKE",
  "severity": "WARNING",
  "meter_id": "MTR000002",
  "household_id": "MAC000002",
  "event_ts": "2026-11-18T10:15:02.123Z",
  "detected_at": "2026-11-18T10:15:31.004Z",
  "consumption_kwh": 1.92,
  "reference_kwh": 0.31,
  "threshold_kwh": 3.0,
  "message": "Hausse brutale : 1.920 kWh contre une moyenne mobile de 0.310 kWh"
}
```

| `alert_type` | Règle (cahier des charges §11.5) | `reference_kwh` |
|---|---|---|
| `THRESHOLD_EXCEEDED` | (a) `consumption_kwh` > seuil du tarif (`tariffs.max_kwh_per_interval`) ou seuil global | seuil appliqué |
| `SUDDEN_SPIKE` | (b) `consumption_kwh` > 4 × moyenne mobile exponentielle du compteur **et** au moins 1,5 kWh au-dessus (réglé sur les données réelles) | moyenne mobile |
| `NO_DATA` | (c) aucune mesure du compteur depuis `no_data_seconds` (temps de traitement) | `null` |

## 4. Sorties HDFS (zones raw et analytics)

| Chemin | Format | Partition | Écrit par |
|---|---|---|---|
| `/datalake/raw/meter_readings/` | JSON lines (champs du §2 + `kafka_partition`, `kafka_offset`, `kafka_ts`, `raw_value` si JSON illisible) | `dt=AAAA-MM-JJ` (date Kafka) | `spark/raw_archiver.py` |
| `/datalake/analytics/realtime/energy_kpi_5min/` | Parquet | `dt` | `spark/realtime_kpis.py` |
| `/datalake/analytics/realtime/meter_kpi_5min/` | Parquet | `dt` | `spark/realtime_kpis.py` |
| `/datalake/analytics/realtime/energy_alerts/` | Parquet | `dt` | `spark/realtime_kpis.py` |

Colonnes de `energy_kpi_5min` : `window_start`, `window_end`, `total_kwh`, `readings`,
`active_meters`, `active_households`, `avg_kwh_per_household`, `avg_kwh_per_reading`,
`est_total_power_kw`, `dt`.

Colonnes de `meter_kpi_5min` : `window_start`, `window_end`, `meter_id`, `household_id`,
`tariff_type`, `total_kwh`, `readings`, `max_kwh`, `dt`.

Le DDL Hive correspondant est dans `hive/realtime_tables.sql` (à intégrer par Lina / Mariem).
