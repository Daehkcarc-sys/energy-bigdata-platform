#!/usr/bin/env python3
"""Prepare the meter-readings subset replayed by meter_producer.py.

Two modes:
  * real data : one or more London Smart Meter CSV files (London Datastore
    "LCL-June2015v2_*.csv" format or Kaggle "halfhourly_dataset" format);
  * --synthetic : realistic generated data, for development when the
    dataset is not downloaded yet.

Outputs (see docs/contrat_donnees_kafka.md):
  <out>/meter_readings_subset.csv   household_id,meter_id,tariff_type,original_ts,consumption_kwh
  <out>/seeds/households.csv, meters.csv, regions.csv, tariffs.csv  (for MySQL)
"""
import argparse
import csv
import math
import os
import random
import sys
from datetime import datetime, timedelta

REGIONS = [
    (1, "Camden"), (2, "Westminster"), (3, "Hackney"),
    (4, "Southwark"), (5, "Croydon"), (6, "Barnet"),
]
# max_kwh_per_interval = threshold used by realtime alert (a) THRESHOLD_EXCEEDED
TARIFFS = [
    # tariff_type, label, price_eur_per_kwh, max_kwh_per_interval
    # thresholds ~ 99.9th percentile of the real half-hourly readings (3.24 kWh)
    ("Std", "Tarif standard", 0.2516, 3.00),
    ("ToU", "Tarif heures pleines / creuses (Time of Use)", 0.2210, 3.50),
]
ACORN_GROUPS = ["Affluent", "Comfortable", "Adversity"]


def meter_num_of(household_id):
    digits = "".join(ch for ch in household_id if ch.isdigit())
    return int(digits) if digits else abs(hash(household_id)) % 1_000_000


def meter_id_of(household_id):
    return "MTR%06d" % meter_num_of(household_id)


def region_of(meter_num):
    return (meter_num % len(REGIONS)) + 1


def parse_ts(value):
    # London Datastore uses 7 fractional digits ("2013-01-01 00:00:00.0000000"): drop them
    value = value.strip().split(".")[0]
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            pass
    raise ValueError("unrecognised timestamp: %r" % value)


def detect_columns(header):
    """Return indexes (id, tariff, ts, kwh, acorn, acorn_grouped) for both CSV layouts."""
    norm = [h.strip().lower() for h in header]

    def find(*candidates):
        for i, h in enumerate(norm):
            if any(h.startswith(c) for c in candidates):
                return i
        return None

    idx = {
        "id": find("lclid"),
        "tariff": find("stdortou"),
        "ts": find("datetime", "tstp"),
        "kwh": find("kwh/hh", "energy"),
        "acorn": norm.index("acorn") if "acorn" in norm else None,
        "acorn_grouped": find("acorn_grouped"),
    }
    if None in (idx["id"], idx["ts"], idx["kwh"]):
        raise SystemExit("Unsupported CSV header: %s" % header)
    return idx


def read_real(files, max_households, tou_households, start, end, seed):
    """Stream the CSV files and keep the first households that have data in the
    period. With tou_households > 0, at most that many ToU households and
    (max_households - tou_households) Std households are kept: in the London
    dataset the ToU households only appear in the last files (135-167)."""
    readings, households = [], {}
    rng = random.Random(seed)
    quota = ({"ToU": tou_households, "Std": max_households - tou_households}
             if tou_households else None)
    taken = {"ToU": 0, "Std": 0}
    for path in files:
        with open(path, newline="", encoding="utf-8") as fh:
            reader = csv.reader(fh)
            idx = detect_columns(next(reader))
            for row in reader:
                if not row:
                    continue
                ts = parse_ts(row[idx["ts"]])
                if (start and ts < start) or (end and ts >= end):
                    continue
                hid = row[idx["id"]].strip()
                if hid not in households:
                    tariff = row[idx["tariff"]].strip() if idx["tariff"] is not None else rng.choice(["Std", "ToU"])
                    full = (taken.get(tariff, 0) >= quota.get(tariff, 0)) if quota \
                        else len(households) >= max_households
                    if full:
                        continue
                    taken[tariff] = taken.get(tariff, 0) + 1
                    households[hid] = {
                        "tariff_type": tariff,
                        "acorn": row[idx["acorn"]].strip() if idx["acorn"] is not None else "",
                        "acorn_grouped": row[idx["acorn_grouped"]].strip() if idx["acorn_grouped"] is not None else "",
                    }
                raw_kwh = row[idx["kwh"]].strip()
                try:
                    kwh = float(raw_kwh)
                except ValueError:
                    kwh = None  # "Null" in the London dataset = invalid reading
                readings.append((hid, ts, kwh))
    return readings, households


def read_synthetic(n_households, start, days, seed):
    rng = random.Random(seed)
    households, readings = {}, []
    for i in range(n_households):
        hid = "MAC%06d" % (i + 2)
        households[hid] = {
            "tariff_type": "ToU" if rng.random() < 0.2 else "Std",
            "acorn": "ACORN-%s" % "ABCDEFGHIJKLMNOPQ"[rng.randrange(17)],
            "acorn_grouped": rng.choice(ACORN_GROUPS),
        }
        base = rng.uniform(0.08, 0.25)       # standby load, kWh per half hour
        peak = rng.uniform(0.3, 0.9)         # evening peak amplitude
        for slot in range(days * 48):
            ts = start + timedelta(minutes=30 * slot)
            h = ts.hour + ts.minute / 60
            daily = (0.35 * math.exp(-((h - 8) ** 2) / 3)
                     + 1.0 * math.exp(-((h - 19) ** 2) / 4))
            kwh = base + peak * daily + rng.gauss(0, 0.03)
            if rng.random() < 0.002:
                kwh *= rng.uniform(3, 6)     # occasional appliance spike
            kwh = None if rng.random() < 0.001 else round(max(kwh, 0.0), 3)
            readings.append((hid, ts, kwh))
    return readings, households


def write_outputs(out_dir, readings, households):
    os.makedirs(os.path.join(out_dir, "seeds"), exist_ok=True)
    readings.sort(key=lambda r: (r[1], r[0]))

    subset = os.path.join(out_dir, "meter_readings_subset.csv")
    with open(subset, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["household_id", "meter_id", "tariff_type", "original_ts", "consumption_kwh"])
        for hid, ts, kwh in readings:
            w.writerow([hid, meter_id_of(hid), households[hid]["tariff_type"],
                        ts.strftime("%Y-%m-%dT%H:%M:%S"), "" if kwh is None else kwh])

    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    seeds = os.path.join(out_dir, "seeds")
    with open(os.path.join(seeds, "regions.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["region_id", "region_name", "updated_at"])
        for rid, name in REGIONS:
            w.writerow([rid, name, now])
    with open(os.path.join(seeds, "tariffs.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["tariff_type", "label", "price_eur_per_kwh", "max_kwh_per_interval", "updated_at"])
        for t in TARIFFS:
            w.writerow([*t, now])
    with open(os.path.join(seeds, "households.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["household_id", "region_id", "tariff_type", "acorn", "acorn_grouped", "updated_at"])
        for hid, h in sorted(households.items()):
            w.writerow([hid, region_of(meter_num_of(hid)), h["tariff_type"], h["acorn"], h["acorn_grouped"], now])
    with open(os.path.join(seeds, "meters.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["meter_num", "meter_id", "household_id", "status", "updated_at"])
        for hid in sorted(households):
            w.writerow([meter_num_of(hid), meter_id_of(hid), hid, "ACTIVE", now])

    slots = len({r[1] for r in readings})
    invalid = sum(1 for r in readings if r[2] is None)
    print("Wrote %s: %d readings, %d households, %d half-hour slots, %d invalid"
          % (subset, len(readings), len(households), slots, invalid))
    print("Wrote seeds to %s" % seeds)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("csv_files", nargs="*", help="London Smart Meter CSV file(s)")
    p.add_argument("--synthetic", action="store_true", help="generate data instead of reading CSV files")
    p.add_argument("--households", type=int, default=200, help="number of households to keep (default 200)")
    p.add_argument("--tou-households", type=int, default=0,
                   help="how many of the households must be on the ToU tariff (real data; give a file >= 135)")
    p.add_argument("--start", default="2013-01-01", help="first day kept, YYYY-MM-DD (default 2013-01-01)")
    p.add_argument("--days", type=int, default=7, help="number of days kept (default 7)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "..", "data"))
    a = p.parse_args()

    start = datetime.strptime(a.start, "%Y-%m-%d")
    end = start + timedelta(days=a.days)
    if a.synthetic:
        readings, households = read_synthetic(a.households, start, a.days, a.seed)
    elif a.csv_files:
        readings, households = read_real(a.csv_files, a.households, a.tou_households, start, end, a.seed)
        seen = {r[0] for r in readings}  # drop households with no reading in the period
        households = {h: v for h, v in households.items() if h in seen}
    else:
        p.error("give CSV files or --synthetic")
    if not readings:
        sys.exit("No reading in the selected period: check --start / --days against the file content.")
    write_outputs(os.path.abspath(a.out), readings, households)


if __name__ == "__main__":
    main()
