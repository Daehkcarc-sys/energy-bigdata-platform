#!/usr/bin/env python3
"""
Generate technical gateway logs for the Flume pipeline.

- Reads active meters from data/seeds/meters.csv
- Reads historical readings from data/meter_readings_subset.csv
- Reuses Kafka reading IDs
- Appends JSON Lines to a file monitored by Flume TAILDIR
"""

import argparse
import csv
import json
import random
import signal
import sys
import time

from datetime import datetime, timezone
from pathlib import Path


# Project paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent
METERS_FILE = PROJECT_ROOT / "data" / "seeds" / "meters.csv"
READINGS_FILE = PROJECT_ROOT / "data" / "meter_readings_subset.csv"
GENERATED_IDS_FILE = PROJECT_ROOT / "data" / "seeds" / "generated_readings.txt"
DEFAULT_OUTPUT = Path("/var/log/energy-gateway/gateway-generator.log")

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


def load_readings(active_meters):
    """Keep only readings belonging to active meters."""

    with open(READINGS_FILE, newline="", encoding="utf-8-sig") as file:
        rows = list(csv.DictReader(file))

    required = {
        "meter_id",
        "household_id",
        "tariff_type",
        "original_ts",
        "consumption_kwh",
    }

    if not rows or not required.issubset(rows[0]):
        raise ValueError("Invalid meter_readings_subset.csv structure")

    readings = [
        row for row in rows
        if row["meter_id"] in active_meters
        and row["household_id"] == active_meters[row["meter_id"]]["household_id"]
    ]

    if not readings:
        raise ValueError("No readings match the active meters")

    return readings


def write_event(file, event):
    """Append one JSON event and flush it immediately."""

    file.write(json.dumps(event, ensure_ascii=False) + "\n")
    file.flush()

def load_generated_ids():
    GENERATED_IDS_FILE.parent.mkdir(parents=True, exist_ok=True)

    if not GENERATED_IDS_FILE.exists():
        return set()

    with open(GENERATED_IDS_FILE, encoding="utf-8") as file:
        return {line.strip() for line in file if line.strip()}
def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--interval",
        type=float,
        default=2.0,
        help="Seconds between measurement events (default: 2)",
    )

    parser.add_argument(
        "--max-events",
        type=int,
        default=0,
        help="Maximum measurement events; 0 means unlimited",
    )

    parser.add_argument(
        "--meters",
        type=int,
        default=5,
        help="Maximum number of active meters to simulate (default: 5)",
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help="Destination log file",
    )

    args = parser.parse_args()

    if args.interval < 0 or args.meters < 1 or args.max_events < 0:
        parser.error("Invalid interval, meters or max-events value")

    try:
        active_meters = load_active_meters()

        # Select a reproducible subset of active meters
        selected_ids = sorted(active_meters)[:args.meters]
        selected_meters = {
            meter_id: active_meters[meter_id]
            for meter_id in selected_ids
        }

        readings = load_readings(selected_meters)

        # Load previously generated reading IDs
        generated_ids = load_generated_ids()

        # Exclude readings already generated
        readings = [
            row for row in readings
            if f"{row['meter_id']}|{row['original_ts']}" not in generated_ids
        ]

        # Keep a reproducible order
        random.Random(42).shuffle(readings)

        print("Previously generated readings:", len(generated_ids))
        print("New readings available:", len(readings))
        if not readings:
            print("No new readings available for the selected meters.")
            return

        args.output.parent.mkdir(parents=True, exist_ok=True)

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)

        print("Gateway log generator started")
        print("Active meters available:", len(active_meters))
        print("Selected meters:", len(selected_meters))
        print("Matching readings:", len(readings))
        print("Output:", args.output)
        print("Interval:", args.interval, "seconds")
        print("Press Ctrl+C to stop\n")

        event_count = 0

        with open(args.output, "a", encoding="utf-8") as log_file:

            # Generate one startup event for each selected gateway
            for meter_id, meter in selected_meters.items():
                if not running:
                    break

                startup_event = {
                    "event_type": "gateway_startup",
                    "log_level": "INFO",
                    "event_ts": iso_utc_now(),
                    "household_id": meter["household_id"],
                    "meter_id": meter_id,
                    "status": "OK",
                    "source": "energy_gateway",
                }

                write_event(log_file, startup_event)
                print("STARTUP:", meter_id)

            # Generate measurement reception events
            while running:
                if args.max_events and event_count >= args.max_events:
                    break

                if not readings:
                    print("No new readings available. Generator stopped.")
                    break

                row = readings.pop()

                meter_id = row["meter_id"]
                original_ts = row["original_ts"]

                event = {
                    "event_type": "measurement_received",
                    "log_level": "INFO",
                    "event_ts": iso_utc_now(),
                    "household_id": row["household_id"],
                    "meter_id": meter_id,
                    "reading_id": f"{meter_id}|{original_ts}",
                    "original_ts": original_ts,
                    "tariff_type": row["tariff_type"],
                    "consumption_kwh": (
                        float(row["consumption_kwh"])
                        if row["consumption_kwh"].strip()
                        else None
                    ),
                    "interval_minutes": 30,
                    "status": "OK",
                    "source": "london_smart_meter",
                }

                with open(GENERATED_IDS_FILE, "a", encoding="utf-8") as ids_file:
                    ids_file.write(event["reading_id"] + "\n")

                event_count += 1

                print(
                    f"[{event_count}] {meter_id} | "
                    f"{event['reading_id']} | "
                    f"{event['consumption_kwh']} kWh"
                )

                time.sleep(args.interval)

        print(f"\nGenerator stopped. Measurement events: {event_count}")

    except (OSError, ValueError, KeyError) as error:
        sys.exit(f"ERROR: {error}")


if __name__ == "__main__":
    main()
