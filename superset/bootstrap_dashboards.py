#!/usr/bin/env python3
"""Create (or update) the Superset objects of the demo through the REST API:

  database  "Hive energy"  hive://localhost:10000/energy   (PyHive -> HiveServer2)
  datasets  the Hive tables used by the charts
  dashboard "Suivi énergétique en temps réel"            (auto-refresh every 30 s)
  dashboard "Analyse des consommations et anomalies"

Idempotent: objects are looked up by name and updated, so it can be re-run any time.
  python superset/bootstrap_dashboards.py [--url http://localhost:8089] [--user admin --password admin]
"""
import argparse
import json
import sys
import time

import requests

DB_NAME = "Hive energy"
SCHEMA = "energy"


def sql_metric(expr, label):
    return {"expressionType": "SQL", "sqlExpression": expr, "label": label}


NO_TIME_FILTER = [{"clause": "WHERE", "expressionType": "SIMPLE", "operator": "TEMPORAL_RANGE",
                   "comparator": "No filter", "subject": None}]

# (dashboard, row, chart name, dataset, viz_type, params)
CHARTS = [
    # ---------------- real time (Flux 4: Kafka -> Spark Structured Streaming -> Parquet -> Hive)
    ("rt", 1, "Consommation du dernier créneau (kWh / 5 min)", "rt_energy_kpi_5min", "big_number",
     {"x_axis": "window_start", "time_grain_sqla": "PT1M", "metric": sql_metric("SUM(total_kwh)", "kWh"),
      "show_trend_line": True, "start_y_axis_at_zero": True, "y_axis_format": ",.1f"}),
    ("rt", 1, "Compteurs actifs", "rt_energy_kpi_5min", "big_number",
     {"x_axis": "window_start", "time_grain_sqla": "PT1M", "metric": sql_metric("MAX(active_meters)", "compteurs"),
      "show_trend_line": True, "y_axis_format": ",d"}),
    ("rt", 1, "Alertes émises", "rt_energy_alerts", "big_number_total",
     {"metric": sql_metric("COUNT(*)", "alertes"), "y_axis_format": ",d"}),
    ("rt", 2, "Consommation totale par fenêtre (kWh)", "rt_energy_kpi_5min", "echarts_timeseries_line",
     {"x_axis": "window_start", "time_grain_sqla": "PT1M",
      "metrics": [sql_metric("SUM(total_kwh)", "kWh total")],
      "groupby": [], "row_limit": 10000, "markerEnabled": True}),
    ("rt", 2, "Puissance estimée du réseau (kW)", "rt_energy_kpi_5min", "echarts_area",
     {"x_axis": "window_start", "time_grain_sqla": "PT1M",
      "metrics": [sql_metric("MAX(est_total_power_kw)", "kW")], "groupby": [], "row_limit": 10000}),
    ("rt", 3, "Alertes par type", "rt_energy_alerts", "pie",
     {"groupby": ["alert_type"], "metric": sql_metric("COUNT(*)", "alertes"),
      "show_labels": True, "label_type": "key_value", "donut": True}),
    ("rt", 3, "Dernières alertes", "rt_energy_alerts", "table",
     {"query_mode": "raw", "all_columns": ["detected_at", "alert_type", "severity", "meter_id",
                                           "consumption_kwh", "reference_kwh", "message"],
      "order_by_cols": [json.dumps(["detected_at", False])], "row_limit": 50}),
    # ---------------- daily analysis (Airflow: Sqoop import -> Spark batch -> Hive -> Sqoop export)
    ("an", 1, "Consommation totale (kWh)", "energy_kpi_daily", "big_number_total",
     {"metric": sql_metric("SUM(total_kwh)", "kWh"), "y_axis_format": ",.0f"}),
    ("an", 1, "Taux de disponibilité des mesures", "energy_kpi_daily", "big_number_total",
     {"metric": sql_metric("SUM(readings_received) / SUM(readings_expected)", "disponibilité"),
      "y_axis_format": ".2%"}),
    ("an", 1, "Anomalies détectées", "anomalies", "big_number_total",
     {"metric": sql_metric("COUNT(*)", "anomalies"), "y_axis_format": ",d"}),
    ("an", 2, "Consommation quotidienne par région (kWh)", "energy_kpi_daily", "echarts_timeseries_bar",
     {"x_axis": "day", "time_grain_sqla": "P1D", "metrics": [sql_metric("SUM(total_kwh)", "kWh")],
      "groupby": ["region_name"], "stack": "Stack", "row_limit": 10000}),
    ("an", 2, "Profil horaire moyen (kWh par foyer)", "consumption_hourly", "echarts_timeseries_bar",
     {"x_axis": "hour", "metrics": [sql_metric("AVG(avg_kwh_per_household)", "kWh / foyer")],
      "groupby": [], "row_limit": 1000, "x_axis_sort_asc": True}),
    ("an", 3, "Qualité de collecte par jour (logs Flume)", "energy_kpi_daily", "echarts_timeseries_bar",
     {"x_axis": "day", "time_grain_sqla": "P1D",
      "metrics": [sql_metric("SUM(invalid_readings)", "mesures invalides"),
                  sql_metric("SUM(gateway_errors)", "erreurs passerelle"),
                  sql_metric("SUM(disconnections)", "déconnexions")],
      "groupby": [], "row_limit": 10000}),
    ("an", 3, "Écart au profil de référence (top foyers)", "consumption_daily_household", "table",
     {"query_mode": "raw", "all_columns": ["day", "household_id", "region_name", "tariff_type",
                                           "total_kwh", "reference_daily_kwh", "deviation_pct", "cost_eur"],
      "order_by_cols": [json.dumps(["deviation_pct", False])], "row_limit": 20,
      "adhoc_filters": [{"clause": "WHERE", "expressionType": "SQL", "sqlExpression": "reference_daily_kwh >= 1 AND completeness >= 0.9"}]}),
    ("an", 4, "Anomalies (seuil tarifaire et pics inhabituels)", "anomalies", "table",
     {"query_mode": "raw", "all_columns": ["reading_ts", "anomaly_type", "meter_id", "region_name",
                                           "tariff_type", "consumption_kwh", "threshold_kwh", "hh_avg_kwh", "zscore"],
      "order_by_cols": [json.dumps(["consumption_kwh", False])], "row_limit": 50}),
]
DASHBOARDS = {
    "rt": {"title": "Suivi énergétique en temps réel", "slug": "energie-temps-reel", "refresh": 30},
    "an": {"title": "Analyse des consommations et anomalies", "slug": "energie-analyse", "refresh": 0},
}


class Superset:
    def __init__(self, url, user, password):
        self.url, self.s = url.rstrip("/"), requests.Session()
        for _ in range(60):
            try:
                if self.s.get(f"{self.url}/health", timeout=5).ok:
                    break
            except requests.RequestException:
                pass
            time.sleep(3)
        r = self.s.post(f"{self.url}/api/v1/security/login",
                        json={"username": user, "password": password, "provider": "db", "refresh": True})
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        csrf = self.s.get(f"{self.url}/api/v1/security/csrf_token/").json()["result"]
        self.s.headers.update({"X-CSRFToken": csrf, "Referer": self.url})

    def call(self, method, path, **kw):
        r = self.s.request(method, f"{self.url}/api/v1/{path}", timeout=300, **kw)
        if not r.ok:
            sys.exit(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
        return r.json()

    def find(self, kind, column, value):
        q = json.dumps({"filters": [{"col": column, "opr": "eq", "value": value}], "page_size": 100})
        res = self.call("GET", f"{kind}/", params={"q": q})["result"]
        return res[0]["id"] if res else None

    def upsert(self, kind, column, value, body):
        oid = self.find(kind, column, value)
        if oid:
            self.call("PUT", f"{kind}/{oid}", json=body)
            return oid
        return self.call("POST", f"{kind}/", json=body)["id"]


def position_json(title, rows):
    """Grid layout: one ROW per entry of `rows` (list of (chart_id, name)), 12 columns wide."""
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}}}
    for r, charts in enumerate(rows, start=1):
        row_id = f"ROW-{r}"
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                       "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        width = 12 // len(charts)
        for chart_id, name in charts:
            cid = f"CHART-{chart_id}"
            pos[row_id]["children"].append(cid)
            pos[cid] = {"type": "CHART", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", row_id],
                        "meta": {"width": width, "height": 50 if r > 1 else 30, "chartId": chart_id,
                                 "sliceName": name}}
    return json.dumps(pos)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default="http://localhost:8089")
    p.add_argument("--user", default="admin")
    p.add_argument("--password", default="admin")
    p.add_argument("--hive-uri", default="hive://hive@localhost:10000/energy")
    a = p.parse_args()

    api = Superset(a.url, a.user, a.password)
    db_id = api.upsert("database", "database_name", DB_NAME, {
        "database_name": DB_NAME, "sqlalchemy_uri": a.hive_uri,
        "expose_in_sqllab": True, "allow_run_async": False,
        "extra": json.dumps({"metadata_cache_timeout": {}, "engine_params": {}}),
    })
    print(f"database {DB_NAME!r} id={db_id}")

    datasets = {}
    for table in sorted({c[3] for c in CHARTS}):
        q = json.dumps({"filters": [{"col": "table_name", "opr": "eq", "value": table}]})
        found = api.call("GET", "dataset/", params={"q": q})["result"]
        if found:
            datasets[table] = found[0]["id"]
            api.call("PUT", f"dataset/{datasets[table]}/refresh")
        else:
            datasets[table] = api.call("POST", "dataset/", json={
                "database": db_id, "schema": SCHEMA, "table_name": table})["id"]
        print(f"dataset {table} id={datasets[table]}")

    dash_ids = {}
    for key, d in DASHBOARDS.items():
        dash_ids[key] = api.upsert("dashboard", "dashboard_title", d["title"], {
            "dashboard_title": d["title"], "slug": d["slug"], "published": True})

    layout = {key: {} for key in DASHBOARDS}
    for key, row, name, table, viz, params in CHARTS:
        form = {"viz_type": viz, "datasource": f"{datasets[table]}__table",
                "adhoc_filters": NO_TIME_FILTER, **params}
        chart_id = api.upsert("chart", "slice_name", name, {
            "slice_name": name, "viz_type": viz, "datasource_id": datasets[table],
            "datasource_type": "table", "params": json.dumps(form),
            "dashboards": [dash_ids[key]]})
        layout[key].setdefault(row, []).append((chart_id, name))
        print(f"chart {name!r} id={chart_id}")

    for key, d in DASHBOARDS.items():
        rows = [layout[key][r] for r in sorted(layout[key])]
        api.call("PUT", f"dashboard/{dash_ids[key]}", json={
            "position_json": position_json(d["title"], rows),
            "json_metadata": json.dumps({"refresh_frequency": d["refresh"], "color_scheme": "supersetColors",
                                         "timed_refresh_immune_slices": [], "expanded_slices": {},
                                         "default_filters": "{}"}),
        })
        print(f"dashboard {d['title']!r}: {a.url}/superset/dashboard/{d['slug']}/")


if __name__ == "__main__":
    main()
