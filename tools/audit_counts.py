#!/usr/bin/env python3
"""Audit Kafka -> HDFS (inspired by Uber's Chaperone, cahier des charges §7.2 / demo step 2).

Compares the number of messages in the topic (sum over partitions of
high watermark - low watermark) with the number of JSON lines archived by
spark/raw_archiver.py. Stop the producer and wait one trigger (30 s) first.

  python tools/audit_counts.py                                  # VM: reads HDFS with `hdfs dfs -cat`
  python tools/audit_counts.py --local-dir dev/_data/datalake/raw/meter_readings   # dev
"""
import argparse
import glob
import os
import subprocess
import sys

from confluent_kafka import Consumer, TopicPartition


def kafka_count(bootstrap, topic):
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "audit-counts", "enable.auto.commit": False})
    md = c.list_topics(topic, timeout=10)
    if topic not in md.topics or md.topics[topic].error:
        sys.exit("topic %s not found" % topic)
    per_partition = {}
    for pid in sorted(md.topics[topic].partitions):
        low, high = c.get_watermark_offsets(TopicPartition(topic, pid), timeout=10)
        per_partition[pid] = high - low
    c.close()
    return per_partition


def local_count(path):
    files = [f for f in glob.glob(os.path.join(path, "dt=*", "part-*")) if not f.endswith(".crc")]
    total = 0
    for f in files:
        with open(f, "rb") as fh:
            total += sum(1 for line in fh if line.strip())
    return total, len(files)


def hdfs_count(path):
    files = subprocess.run(["hdfs", "dfs", "-ls", "-C", path + "/dt=*/part-*"],
                           capture_output=True, text=True).stdout.split()
    if not files:
        return 0, 0
    out = subprocess.run("hdfs dfs -cat '%s/dt=*/part-*' | grep -c ." % path,
                         shell=True, capture_output=True, text=True).stdout.strip()
    return int(out or 0), len(files)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="meter_readings")
    p.add_argument("--hdfs-dir", default="/datalake/raw/meter_readings")
    p.add_argument("--local-dir", help="count a local folder instead of HDFS (dev)")
    a = p.parse_args()

    parts = kafka_count(a.bootstrap, a.topic)
    in_kafka = sum(parts.values())
    lines, nfiles = local_count(a.local_dir) if a.local_dir else hdfs_count(a.hdfs_dir)

    print("Kafka  %-16s %8d messages  %s" % (a.topic, in_kafka,
                                              " ".join("p%d=%d" % kv for kv in parts.items())))
    print("HDFS   %-16s %8d lines     (%d files)" % ("raw zone", lines, nfiles))
    diff = in_kafka - lines
    if diff == 0:
        print("OK: no message lost, no duplicate")
    else:
        print("DIFF %+d (%s) — producer still running or last trigger not written yet?"
              % (diff, "missing in HDFS" if diff > 0 else "extra lines in HDFS"))
        sys.exit(1)


if __name__ == "__main__":
    main()
