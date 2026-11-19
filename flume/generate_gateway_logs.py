#!/usr/bin/env python3
"""
Generate technical gateway logs for the Flume pipeline (Flux 2).

- Reads active meters from data/seeds/meters.csv and tariff thresholds from
  data/seeds/tariffs.csv
- Replays data/meter_readings_subset.csv slot by slot, in the same order and
  at the same pace as producer/meter_producer.py (--slot-seconds)
- Reuses the Kafka reading IDs (reading_id = meter_id|original_ts)
- Appends JSON Lines to a file monitored by Flume TAILDIR

Event types (cahier des charges §8 / §11.3):
  gateway_startup        INFO   one per gateway at start
  measurement_received   INFO   a valid reading reached the gateway
  invalid_measurement    WARN   reading missing (null) or negative
  consumption_alert      WARN   reading above the tariff threshold
  connection_lost        ERROR  gateway disconnected: its readings are lost
  connection_restored    INFO   gateway back online, with the gap length
  gateway_error          ERROR  technical error (timeout, checksum...), reading lost

Availability rate for the batch job = measurement_received / readings expected.
"""

import argparse
import csv
import json
import random
import signal
import sys
import time
from datetime import datetime, timezone
from itertools import groupby
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
METERS_FILE = PROJECT_ROOT / "data" / "seeds" / "meters.csv"
TARIFFS_FILE = PROJECT_ROOT / "data" / "seeds" / "tariffs.csv"
READINGS_FILE = PROJECT_ROOT / "data" / "meter_readings_subset.csv"
DEFAULT_OUTPUT = Path("/var/log/energy-gateway/gateway-generator.log")

ERROR_CODES = ["READ_TIMEOUT", "CHECKSUM_MISMATCH", "BUFFER_OVERFLOW", "AUTH_FAILURE"]

running = True


def stop(*_):
    global running
    running = False


def iso_utc_now():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def load_active_meters():
    """Load active meters from the project's seed CSV."""
    with open(METERS_FILE, newline="", encoding="utf-8-sig") as file:
        rows = list(csv.DictReader(file))

    required = {"meter_id", "household_id", "status"}
    if not rows or not required.issubset(rows[0]):
        raise ValueError("Invalid meters.csv structure")

    active = {
        row["meter_id"]: row
        for row in rows
        if row["status"].strip().upper() == "ACTIVE"
    }
    if not active:
        raise ValueError("No ACTIVE meter found")
    return active


def load_thresholds():
    """tariff_type -> max_kwh_per_interval (same thresholds as the Spark alerts)."""
    if not TARIFFS_FILE.exists():
        return {}
    with open(TARIFFS_FILE, newline="", encoding="utf-8-sig") as file:
        return {r["tariff_type"]: float(r["max_kwh_per_interval"]) for r in csv.DictReader(file)}


def load_slots(meters):
    """Readings of the selected meters, grouped by half-hour slot, in time order."""
    with open(READINGS_FILE, newline="", encoding="utf-8-sig") as file:
        rows = list(csv.DictReader(file))

    required = {"meter_id", "household_id", "tariff_type", "original_ts", "consumption_kwh"}
    if not rows or not required.issubset(rows[0]):
        raise ValueError("Invalid meter_readings_subset.csv structure")

    rows = [
        row for row in rows
        if row["meter_id"] in meters
        and row["household_id"] == meters[row["meter_id"]]["household_id"]
    ]
    if not rows:
        raise ValueError("No readings match the active meters")

    rows.sort(key=lambda r: (r["original_ts"], r["meter_id"]))
    return [(ts, list(g)) for ts, g in groupby(rows, key=lambda r: r["original_ts"])]


def write_event(file, event):
    """Append one JSON event and flush it immediately (TAILDIR sees it at once)."""
    file.write(json.dumps(event, ensure_ascii=False) + "\n")
    file.flush()


def base_event(event_type, level, meter, status):
    return {
        "event_type": event_type,
        "log_level": level,
        "event_ts": iso_utc_now(),
        "household_id": meter["household_id"],
        "meter_id": meter["meter_id"],
        "status": status,
        "source": "energy_gateway",
    }


def reading_fields(row, kwh):
    return {
        "reading_id": f"{row['meter_id']}|{row['original_ts']}",
        "original_ts": row["original_ts"],
        "tariff_type": row["tariff_type"],
        "consumption_kwh": kwh,
        "interval_minutes": 30,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--slot-seconds", type=float, default=5.0,
                        help="real seconds per half-hour slot; use the producer's value (default: 5)")
    parser.add_argument("--max-slots", type=int, default=0, help="stop after N slots; 0 means all")
    parser.add_argument("--start-slot", type=int, default=0, help="skip the first N slots")
    parser.add_argument("--meters", type=int, default=0,
                        help="number of active meters to simulate; 0 means all (default)")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="destination log file")
    parser.add_argument("--disconnect-rate", type=float, default=0.002,
                        help="probability per meter and slot of a connection loss (default: 0.002)")
    parser.add_argument("--max-outage-slots", type=int, default=6,
                        help="longest disconnection, in slots (default: 6 = 3 hours)")
    parser.add_argument("--error-rate", type=float, default=0.003,
                        help="probability per reading of a gateway error (default: 0.003)")
    parser.add_argument("--invalid-rate", type=float, default=0.002,
                        help="probability per reading of a simulated sensor fault "
                             "(null or negative value); real nulls are always kept (default: 0.002)")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    if args.slot_seconds < 0 or args.meters < 0 or args.max_slots < 0 or args.start_slot < 0:
        parser.error("Invalid slot-seconds, meters, max-slots or start-slot value")

    try:
        active_meters = load_active_meters()
        selected_ids = sorted(active_meters)[:args.meters] if args.meters else sorted(active_meters)
        meters = {m: active_meters[m] for m in selected_ids}
        thresholds = load_thresholds()
        slots = load_slots(meters)[args.start_slot:]
        if args.max_slots:
            slots = slots[:args.max_slots]
    except (OSError, ValueError, KeyError) as error:
        sys.exit(f"ERROR: {error}")

    rng = random.Random(args.seed)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    print("Gateway log generator started")
    print("Selected meters:", len(meters), "| slots:", len(slots),
          f"({slots[0][0]} -> {slots[-1][0]})" if slots else "")
    print("Output:", args.output, "| slot every", args.slot_seconds, "s | Ctrl+C to stop\n")

    counts = {}
    outage = {}  # meter_id -> remaining slots offline

    def emit(log_file, event):
        write_event(log_file, event)
        counts[event["event_type"]] = counts.get(event["event_type"], 0) + 1

    with open(args.output, "a", encoding="utf-8") as log_file:
        for meter_id, meter in meters.items():
            emit(log_file, base_event("gateway_startup", "INFO", meter, "OK"))

        for slot_no, (original_ts, rows) in enumerate(slots, start=1):
            if not running:
                break
            t0 = time.monotonic()

            for row in rows:
                meter = meters[row["meter_id"]]
                mid = row["meter_id"]

                # disconnection: no reading reaches the gateway while offline
                if mid in outage:
                    outage[mid] -= 1
                    if outage[mid] > 0:
                        continue
                    del outage[mid]
                    event = base_event("connection_restored", "INFO", meter, "OK")
                    event["original_ts"] = original_ts
                    emit(log_file, event)
                elif rng.random() < args.disconnect_rate:
                    outage[mid] = rng.randint(1, args.max_outage_slots)
                    event = base_event("connection_lost", "ERROR", meter, "DISCONNECTED")
                    event["original_ts"] = original_ts
                    event["expected_outage_slots"] = outage[mid]
                    emit(log_file, event)
                    continue

                raw = row["consumption_kwh"].strip()
                kwh = float(raw) if raw else None
                if kwh is not None and rng.random() < args.invalid_rate:
                    kwh = rng.choice([None, -round(kwh, 3) - 0.001])  # simulated sensor fault

                if rng.random() < args.error_rate:
                    event = base_event("gateway_error", "ERROR", meter, "FAILED")
                    event.update(reading_fields(row, None))
                    event["error_code"] = rng.choice(ERROR_CODES)
                    emit(log_file, event)
                    continue

                if kwh is None or kwh < 0:
                    event = base_event("invalid_measurement", "WARN", meter, "INVALID")
                    event.update(reading_fields(row, kwh))
                    event["reason"] = "null_value" if kwh is None else "negative_value"
                    emit(log_file, event)
                    continue

                event = base_event("measurement_received", "INFO", meter, "OK")
                event.update(reading_fields(row, kwh))
                emit(log_file, event)

                threshold = thresholds.get(row["tariff_type"])
                if threshold is not None and kwh > threshold:
                    event = base_event("consumption_alert", "WARN", meter, "ALERT")
                    event.update(reading_fields(row, kwh))
                    event["threshold_kwh"] = threshold
                    emit(log_file, event)

            print(f"slot {slot_no:4d}  original_ts={original_ts}  offline={len(outage)}  "
                  + " ".join(f"{k}={v}" for k, v in sorted(counts.items())))
            time.sleep(max(0.0, args.slot_seconds - (time.monotonic() - t0)))

    print("\nGenerator stopped.", counts)


if __name__ == "__main__":
    main()
