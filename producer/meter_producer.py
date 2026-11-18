#!/usr/bin/env python3
"""Replay smart-meter readings into the Kafka topic `meter_readings` (Flux 1 / 4).

The subset produced by prepare_dataset.py is replayed slot by slot: every
`--slot-seconds` seconds, all the readings of the next half-hour slot are
published (one message per meter, key = meter_id). Each message keeps the
original timestamp (original_ts) and gets an emission timestamp (event_ts)
used by Spark windows. Message format: docs/contrat_donnees_kafka.md.

Demo hooks:
  --spike-meter MTR000002 --spike-at-slot 20 --spike-kwh 4.5   -> alert (a) and (b)
  --silence-meter MTR000003 --silence-at-slot 30               -> alert (c) NO_DATA
"""
import argparse
import csv
import json
import signal
import sys
import time
from datetime import datetime, timezone
from itertools import groupby

from confluent_kafka import Producer

running = True


def stop(*_):
    global running
    running = False


def iso_utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def load_slots(path):
    with open(path, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    rows.sort(key=lambda r: (r["original_ts"], r["meter_id"]))
    return [(ts, list(g)) for ts, g in groupby(rows, key=lambda r: r["original_ts"])]


def build_message(row, source, kwh_override=None):
    raw = row["consumption_kwh"].strip()
    kwh = kwh_override if kwh_override is not None else (float(raw) if raw else None)
    return {
        "reading_id": "%s|%s" % (row["meter_id"], row["original_ts"]),
        "meter_id": row["meter_id"],
        "household_id": row["household_id"],
        "tariff_type": row["tariff_type"],
        "original_ts": row["original_ts"],
        "event_ts": iso_utc_now(),
        "consumption_kwh": kwh,
        "interval_minutes": 30,
        "source": source,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="meter_readings")
    p.add_argument("--input", default="data/meter_readings_subset.csv")
    p.add_argument("--source", default="london_smart_meter", help="value of the 'source' field")
    p.add_argument("--slot-seconds", type=float, default=5.0,
                   help="real seconds between two half-hour slots (default 5 => 1 day replayed in 4 min)")
    p.add_argument("--max-slots", type=int, default=0, help="stop after N slots (0 = all)")
    p.add_argument("--loop", action="store_true", help="restart from the first slot at the end")
    p.add_argument("--send-invalid", action="store_true", help="also send readings whose kWh is null")
    p.add_argument("--spike-meter", help="meter_id that receives an abnormal reading")
    p.add_argument("--spike-at-slot", type=int, default=20)
    p.add_argument("--spike-kwh", type=float, default=4.5)
    p.add_argument("--silence-meter", help="meter_id that stops emitting (NO_DATA alert)")
    p.add_argument("--silence-at-slot", type=int, default=30)
    a = p.parse_args()

    slots = load_slots(a.input)
    if not slots:
        sys.exit("No reading in %s" % a.input)
    print("Loaded %d slots (%s -> %s), %d meters"
          % (len(slots), slots[0][0], slots[-1][0], len({r["meter_id"] for r in slots[0][1]})))

    producer = Producer({
        "bootstrap.servers": a.bootstrap,
        "client.id": "meter-producer",
        "acks": "all",
        "enable.idempotence": True,      # no duplicate on retry
        "linger.ms": 20,
        "compression.type": "lz4",
    })
    stats = {"sent": 0, "failed": 0, "skipped_invalid": 0}

    def on_delivery(err, _msg):
        if err is not None:
            stats["failed"] += 1
            print("delivery failed: %s" % err, file=sys.stderr)
        else:
            stats["sent"] += 1

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    slot_no = 0
    while running:
        for original_ts, rows in slots:
            if not running or (a.max_slots and slot_no >= a.max_slots):
                break
            t0 = time.monotonic()
            for row in rows:
                if a.silence_meter and row["meter_id"] == a.silence_meter and slot_no >= a.silence_at_slot:
                    continue
                override = a.spike_kwh if (a.spike_meter == row["meter_id"] and slot_no == a.spike_at_slot) else None
                msg = build_message(row, a.source, override)
                if msg["consumption_kwh"] is None and not a.send_invalid:
                    stats["skipped_invalid"] += 1
                    continue
                producer.produce(a.topic, key=msg["meter_id"], value=json.dumps(msg).encode("utf-8"),
                                 on_delivery=on_delivery)
                producer.poll(0)
            producer.flush(10)
            slot_no += 1
            if a.spike_meter and slot_no - 1 == a.spike_at_slot:
                print("  >> spike injected on %s (%.2f kWh)" % (a.spike_meter, a.spike_kwh))
            if a.silence_meter and slot_no - 1 == a.silence_at_slot:
                print("  >> %s silenced from now on" % a.silence_meter)
            print("slot %4d  original_ts=%s  messages=%d  total_sent=%d  failed=%d"
                  % (slot_no, original_ts, len(rows), stats["sent"], stats["failed"]))
            time.sleep(max(0.0, a.slot_seconds - (time.monotonic() - t0)))
        if not a.loop or (a.max_slots and slot_no >= a.max_slots):
            break

    producer.flush(30)
    print("Done: %(sent)d sent, %(failed)d failed, %(skipped_invalid)d invalid readings skipped" % stats)


if __name__ == "__main__":
    main()
