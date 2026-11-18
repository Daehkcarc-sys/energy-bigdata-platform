#!/usr/bin/env python3
"""Send one hand-made reading to `meter_readings` (demo step 5: trigger an alert).

  python producer/send_test_reading.py --meter-id MTR000002 --household-id MAC000002 --kwh 4.5
"""
import argparse
import json
from datetime import datetime, timezone

from confluent_kafka import Producer


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="meter_readings")
    p.add_argument("--meter-id", required=True)
    p.add_argument("--household-id", required=True)
    p.add_argument("--tariff-type", default="Std")
    p.add_argument("--kwh", type=float, required=True)
    a = p.parse_args()

    now = datetime.now(timezone.utc)
    msg = {
        "reading_id": "%s|manual-%s" % (a.meter_id, now.strftime("%Y%m%dT%H%M%S")),
        "meter_id": a.meter_id,
        "household_id": a.household_id,
        "tariff_type": a.tariff_type,
        "original_ts": now.strftime("%Y-%m-%dT%H:%M:%S"),
        "event_ts": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "consumption_kwh": a.kwh,
        "interval_minutes": 30,
        "source": "manual_test",
    }
    producer = Producer({"bootstrap.servers": a.bootstrap, "acks": "all"})
    producer.produce(a.topic, key=a.meter_id, value=json.dumps(msg).encode("utf-8"))
    producer.flush(10)
    print("sent:", json.dumps(msg))


if __name__ == "__main__":
    main()
