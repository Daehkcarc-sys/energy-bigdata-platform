#!/usr/bin/env python3
"""Offline dashboard preview, generated from the REAL outputs of the pipeline (Parquet).

Same charts as the two Superset dashboards (superset/bootstrap_dashboards.py), in one
self-contained HTML file (Chart.js embedded): it opens in any browser, without network,
without Hive or Superset running. Backup for the demo, not a replacement for Superset.

  python tools/build_dashboard_preview.py [--datalake dev/_data/datalake] [--out demo/dashboard_preview.html]
"""
import argparse
import json
from datetime import datetime
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent


def read(datalake, rel):
    path = Path(datalake) / rel
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--datalake", default=str(ROOT / "dev/_data/datalake"))
    p.add_argument("--out", default=str(ROOT / "demo/dashboard_preview.html"))
    a = p.parse_args()
    dl = a.datalake

    # ------------------------------------------------------------ real time (Flux 4)
    kpi = read(dl, "analytics/realtime/energy_kpi_5min").sort_values("window_start")
    alerts = read(dl, "analytics/realtime/energy_alerts").sort_values("detected_at", ascending=False)
    per_meter = read(dl, "analytics/realtime/meter_kpi_5min")
    exact_meters = int(per_meter.groupby("window_start")["meter_id"].nunique().max()) if len(per_meter) else 0
    rt = {
        "labels": [t.strftime("%H:%M") for t in kpi["window_start"]],
        "total_kwh": kpi["total_kwh"].round(1).tolist(),
        "avg_hh": kpi["avg_kwh_per_household"].round(3).tolist(),
        "power": kpi["est_total_power_kw"].round(0).tolist(),
        "last_kwh": float(kpi["total_kwh"].iloc[-1]) if len(kpi) else 0,
        "meters": exact_meters,
        "alerts_total": int(len(alerts)),
        "alerts_by_type": alerts["alert_type"].value_counts().to_dict(),
        "last_alerts": [
            {"t": r.detected_at.strftime("%H:%M:%S"), "type": r.alert_type, "sev": r.severity,
             "meter": r.meter_id, "kwh": None if pd.isna(r.consumption_kwh) else round(r.consumption_kwh, 3),
             "msg": r.message}
            for r in alerts.head(12).itertuples()],
    }

    # ------------------------------------------------------------ daily analysis (batch)
    daily = read(dl, "analytics/energy_kpi_daily")
    daily["day"] = pd.to_datetime(daily["day"]).dt.strftime("%Y-%m-%d")
    days = sorted(daily["day"].unique())
    regions = sorted(daily["region_name"].unique())
    by_region = {r: [round(float(daily[(daily.day == d) & (daily.region_name == r)]["total_kwh"].sum()), 1)
                     for d in days] for r in regions}
    quality = daily.groupby("day")[["invalid_readings", "gateway_errors", "disconnections"]].sum().reindex(days)
    hourly = read(dl, "analytics/consumption_hourly").groupby("hour")["avg_kwh_per_household"].mean()
    anomalies = read(dl, "analytics/anomalies").sort_values("consumption_kwh", ascending=False)
    hh = read(dl, "analytics/consumption_daily_household")
    # households with a meaningful reference (>= 1 kWh/day), best day of each household
    hh = (hh[(hh["completeness"] >= 0.9) & (hh["reference_daily_kwh"] >= 1)]
          .sort_values("deviation_pct", ascending=False).drop_duplicates("household_id"))
    an = {
        "total_kwh": round(float(daily["total_kwh"].sum()), 0),
        "availability": float(daily["readings_received"].sum() / daily["readings_expected"].sum()),
        "anomalies": int(len(anomalies)),
        "households": int(read(dl, "analytics/consumption_daily_household")["household_id"].nunique()),
        "days": days, "regions": regions, "by_region": by_region,
        "hours": [int(h) for h in hourly.index], "hourly": hourly.round(3).tolist(),
        "invalid": quality["invalid_readings"].fillna(0).astype(int).tolist(),
        "errors": quality["gateway_errors"].fillna(0).astype(int).tolist(),
        "disconnections": quality["disconnections"].fillna(0).astype(int).tolist(),
        "top_dev": [{"hh": r.household_id, "region": r.region_name, "tariff": r.tariff_type,
                     "kwh": round(r.total_kwh, 2), "ref": round(r.reference_daily_kwh, 2),
                     "dev": round(r.deviation_pct, 1), "cost": round(r.cost_eur, 2)}
                    for r in hh.head(10).itertuples()],
        "anomaly_rows": [{"ts": r.reading_ts.strftime("%Y-%m-%d %H:%M"), "type": r.anomaly_type,
                          "meter": r.meter_id, "region": r.region_name, "tariff": r.tariff_type,
                          "kwh": round(r.consumption_kwh, 3), "thr": round(r.threshold_kwh, 2),
                          "z": None if pd.isna(r.zscore) else round(r.zscore, 1)}
                         for r in anomalies.head(12).itertuples()],
    }

    data = {"rt": rt, "an": an, "generated": datetime.now().strftime("%d/%m/%Y %H:%M")}
    chart_js = (ROOT / "tools/vendor/chart.umd.min.js").read_text(encoding="utf-8")
    html = TEMPLATE.replace("/*CHARTJS*/", chart_js).replace("/*DATA*/", json.dumps(data, ensure_ascii=False))
    Path(a.out).write_text(html, encoding="utf-8")
    print(f"wrote {a.out}: {len(rt['labels'])} real-time windows, {len(days)} days, "
          f"{an['anomalies']} anomalies, {rt['alerts_total']} alerts")


TEMPLATE = r"""<!doctype html>
<html lang="fr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Suivi énergétique — tableaux de bord</title>
<style>
:root{--bg:#f4f7f5;--card:#fff;--ink:#14231d;--muted:#5d6e67;--line:#dbe5e0;--brand:#0b6e4f;--brand2:#e8f3ee;
--warn:#c77d0a;--crit:#b3261e;--ok:#1d7a4f}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){--bg:#0f1714;--card:#17221e;--ink:#e6efe9;--muted:#9bb0a6;
--line:#2a3a33;--brand:#4cc79b;--brand2:#1d2e27}}
:root[data-theme="dark"]{--bg:#0f1714;--card:#17221e;--ink:#e6efe9;--muted:#9bb0a6;--line:#2a3a33;--brand:#4cc79b;--brand2:#1d2e27}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,Arial,sans-serif}
header{padding:20px 24px 0;max-width:1320px;margin:auto}
h1{font-size:22px;margin:0 0 4px}.sub{color:var(--muted);font-size:13px}
nav{display:flex;gap:8px;margin:16px 0 0;flex-wrap:wrap}
nav button{border:1px solid var(--line);background:var(--card);color:var(--ink);padding:8px 14px;border-radius:999px;cursor:pointer;font:inherit}
nav button.on{background:var(--brand);border-color:var(--brand);color:#fff}
main{max-width:1320px;margin:auto;padding:16px 24px 40px}
.grid{display:grid;gap:16px;grid-template-columns:repeat(12,1fr)}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:16px;min-width:0}
.c3{grid-column:span 4}.c6{grid-column:span 6}.c12{grid-column:span 12}.c7{grid-column:span 7}.c5{grid-column:span 5}
@media (max-width:900px){.c3,.c6,.c7,.c5{grid-column:span 12}}
.card h2{font-size:14px;margin:0 0 10px;color:var(--muted);font-weight:600}
.big{font-size:34px;font-weight:700;letter-spacing:-.5px}.unit{font-size:15px;color:var(--muted);font-weight:500;margin-left:4px}
.note{font-size:12px;color:var(--muted);margin-top:4px}
.chart{position:relative;height:280px}
table{width:100%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line);white-space:nowrap}
th{color:var(--muted);font-weight:600}td.num{text-align:right;font-variant-numeric:tabular-nums}.wrap{overflow-x:auto}
.tag{display:inline-block;padding:1px 8px;border-radius:999px;font-size:11px;font-weight:600;background:var(--brand2);color:var(--brand)}
.tag.CRITICAL,.tag.THRESHOLD_EXCEEDED{background:#fbe4e2;color:var(--crit)}.tag.WARNING,.tag.UNUSUAL_PEAK,.tag.SUDDEN_SPIKE{background:#fdf0dc;color:var(--warn)}
.tag.NO_DATA{background:#e7e9f6;color:#3b4aa8}
.banner{background:var(--brand2);border:1px solid var(--line);border-radius:10px;padding:8px 12px;font-size:12.5px;color:var(--muted);margin-top:12px}
.tab{display:none}.tab.on{display:block}
</style></head><body>
<header>
  <h1>Plateforme Big Data — suivi énergétique</h1>
  <div class="sub">200 foyers londoniens (London Smart Meter, 1–7 janvier 2013) · Kafka · Flume · Sqoop · HDFS · Spark · Hive</div>
  <nav><button class="on" data-tab="rt">Suivi énergétique en temps réel</button><button data-tab="an">Analyse des consommations et anomalies</button></nav>
  <div class="banner" id="banner"></div>
</header>
<main>
<section class="tab on" id="rt"><div class="grid">
  <div class="card c3"><h2>Consommation du dernier créneau</h2><div class="big" id="k_last"></div><div class="note">fenêtre Spark Structured Streaming</div></div>
  <div class="card c3"><h2>Compteurs actifs</h2><div class="big" id="k_meters"></div><div class="note">compteurs distincts dans une fenêtre</div></div>
  <div class="card c3"><h2>Alertes émises (topic energy_alerts)</h2><div class="big" id="k_alerts"></div><div class="note">seuil tarifaire · hausse brutale · absence de données</div></div>
  <div class="card c7"><h2>Consommation totale par fenêtre (kWh)</h2><div class="chart"><canvas id="c_rt"></canvas></div></div>
  <div class="card c5"><h2>Puissance estimée du réseau (kW)</h2><div class="chart"><canvas id="c_pw"></canvas></div></div>
  <div class="card c5"><h2>Alertes par type</h2><div class="chart"><canvas id="c_al"></canvas></div></div>
  <div class="card c7"><h2>Dernières alertes</h2><div class="wrap"><table id="t_al"></table></div></div>
</div></section>
<section class="tab" id="an"><div class="grid">
  <div class="card c3"><h2>Consommation totale</h2><div class="big" id="k_tot"></div><div class="note" id="k_tot_n"></div></div>
  <div class="card c3"><h2>Taux de disponibilité des mesures</h2><div class="big" id="k_av"></div><div class="note">mesures reçues (Kafka) / attendues (compteurs Sqoop × 48)</div></div>
  <div class="card c3"><h2>Anomalies détectées</h2><div class="big" id="k_an"></div><div class="note">seuil du tarif ou pic &gt; 4 écarts-types</div></div>
  <div class="card c7"><h2>Consommation quotidienne par région (kWh)</h2><div class="chart"><canvas id="c_reg"></canvas></div></div>
  <div class="card c5"><h2>Profil horaire moyen (kWh par foyer et par heure)</h2><div class="chart"><canvas id="c_hr"></canvas></div></div>
  <div class="card c5"><h2>Qualité de collecte par jour (logs Flume)</h2><div class="chart"><canvas id="c_q"></canvas></div></div>
  <div class="card c7"><h2>Écart au profil de référence (foyers ≥ 1 kWh/jour, meilleur jour)</h2><div class="wrap"><table id="t_dev"></table></div></div>
  <div class="card c12"><h2>Anomalies (seuil tarifaire et pics inhabituels)</h2><div class="wrap"><table id="t_an"></table></div></div>
</div></section>
</main>
<script>/*CHARTJS*/</script>
<script>
const D = /*DATA*/;
const css = n => getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const fmt = (v, d=0) => v == null ? "—" : Number(v).toLocaleString("fr-FR", {maximumFractionDigits:d, minimumFractionDigits:d});
const PAL = ["#0b6e4f","#e0a526","#3b7dd8","#c2185b","#7b5ea7","#3aa39a"];
document.getElementById("banner").textContent =
  "Aperçu hors ligne généré le " + D.generated + " à partir des sorties réelles du pipeline (Parquet écrit par Spark). " +
  "Les mêmes graphiques sont créés dans Superset sur Hive par superset/bootstrap_dashboards.py.";
const tag = s => `<span class="tag ${s}">${s}</span>`;
function base(){ Chart.defaults.color = css("--muted"); Chart.defaults.borderColor = css("--line");
  Chart.defaults.font.family = "system-ui,Segoe UI,Arial"; Chart.defaults.maintainAspectRatio = false; }
base();
const R = D.rt, A = D.an;
document.getElementById("k_last").innerHTML = fmt(R.last_kwh,1) + '<span class="unit">kWh</span>';
document.getElementById("k_meters").textContent = fmt(R.meters);
document.getElementById("k_alerts").textContent = fmt(R.alerts_total);
new Chart(c_rt, {type:"line", data:{labels:R.labels, datasets:[
  {label:"kWh", data:R.total_kwh, borderColor:PAL[0], backgroundColor:PAL[0]+"22", fill:true, tension:.3, pointRadius:3}]},
  options:{plugins:{legend:{display:false}}, interaction:{mode:"index",intersect:false}, scales:{y:{title:{display:true,text:"kWh par fenêtre"}}}}});
new Chart(c_pw, {type:"line", data:{labels:R.labels, datasets:[{label:"kW", data:R.power, fill:true,
  borderColor:PAL[2], backgroundColor:PAL[2]+"33", tension:.3, pointRadius:0}]}, options:{plugins:{legend:{display:false}}}});
new Chart(c_al, {type:"doughnut", data:{labels:Object.keys(R.alerts_by_type), datasets:[{data:Object.values(R.alerts_by_type),
  backgroundColor:["#b3261e","#e0a526","#3b4aa8"]}]}, options:{plugins:{legend:{position:"right"}}}});
t_al.innerHTML = "<tr><th>Heure</th><th>Type</th><th>Compteur</th><th class=num>kWh</th><th>Message</th></tr>" +
  R.last_alerts.map(r => `<tr><td>${r.t}</td><td>${tag(r.type)}</td><td>${r.meter}</td><td class=num>${fmt(r.kwh,3)}</td><td>${r.msg}</td></tr>`).join("");
document.getElementById("k_tot").innerHTML = fmt(A.total_kwh) + '<span class="unit">kWh</span>';
document.getElementById("k_tot_n").textContent = A.households + " foyers · " + A.days.length + " jours";
document.getElementById("k_av").textContent = (A.availability*100).toLocaleString("fr-FR",{maximumFractionDigits:2}) + " %";
document.getElementById("k_an").textContent = fmt(A.anomalies);
new Chart(c_reg, {type:"bar", data:{labels:A.days, datasets:A.regions.map((r,i)=>({label:r, data:A.by_region[r], backgroundColor:PAL[i%6]}))},
  options:{scales:{x:{stacked:true},y:{stacked:true,title:{display:true,text:"kWh"}}}}});
new Chart(c_hr, {type:"bar", data:{labels:A.hours.map(h=>h+"h"), datasets:[{label:"kWh / foyer", data:A.hourly, backgroundColor:PAL[0]}]},
  options:{plugins:{legend:{display:false}}}});
new Chart(c_q, {type:"bar", data:{labels:A.days, datasets:[
  {label:"mesures invalides", data:A.invalid, backgroundColor:"#e0a526"},
  {label:"erreurs passerelle", data:A.errors, backgroundColor:"#b3261e"},
  {label:"déconnexions", data:A.disconnections, backgroundColor:"#3b4aa8"}]}});
t_dev.innerHTML = "<tr><th>Foyer</th><th>Région</th><th>Tarif</th><th class=num>kWh jour</th><th class=num>Référence</th><th class=num>Écart</th><th class=num>Coût €</th></tr>" +
  A.top_dev.map(r => `<tr><td>${r.hh}</td><td>${r.region}</td><td>${r.tariff}</td><td class=num>${fmt(r.kwh,2)}</td><td class=num>${fmt(r.ref,2)}</td><td class=num>+${fmt(r.dev,1)} %</td><td class=num>${fmt(r.cost,2)}</td></tr>`).join("");
t_an.innerHTML = "<tr><th>Relevé</th><th>Type</th><th>Compteur</th><th>Région</th><th>Tarif</th><th class=num>kWh</th><th class=num>Seuil</th><th class=num>z-score</th></tr>" +
  A.anomaly_rows.map(r => `<tr><td>${r.ts}</td><td>${tag(r.type)}</td><td>${r.meter}</td><td>${r.region}</td><td>${r.tariff}</td><td class=num>${fmt(r.kwh,3)}</td><td class=num>${fmt(r.thr,2)}</td><td class=num>${fmt(r.z,1)}</td></tr>`).join("");
document.querySelectorAll("nav button").forEach(b => b.onclick = () => {
  document.querySelectorAll("nav button,.tab").forEach(e => e.classList.remove("on"));
  b.classList.add("on"); document.getElementById(b.dataset.tab).classList.add("on");
  Object.values(Chart.instances).forEach(c => c.resize());
});
</script></body></html>
"""

if __name__ == "__main__":
    main()
