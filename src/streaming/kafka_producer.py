"""
TV3 - Mock IoT Vibration Producer:
Replays NASA IMS Bearing CSV rows into an Apache Kafka topic as JSON messages
to simulate real-time sensor streams without needing physical hardware.
"""

import argparse
import csv
import json
import os
import time
from collections import defaultdict, deque
from kafka import KafkaProducer


def load_rows(csv_path, test_set):
    by_ts = defaultdict(lambda: defaultdict(list))
    with open(csv_path, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if float(r["rms"]) <= 0.01:  # same dead-reading filter as the batch ETL
                continue
            ts = r["timestamp"]
            b = int(r["bearing"])
            by_ts[ts][b].append(
                {
                    "rms": float(r["rms"]),
                    "kurtosis": float(r["kurtosis_pearson"]),
                    "skewness": float(r["skewness"]),
                    "variance": float(r["variance"]),
                    "peak2peak": float(r["peak2peak"]),
                }
            )
    events = []
    # Last 5 snapshots per bearing, computed BEFORE stride/start-pct so SMA5 matches training
    rms_hist = defaultdict(lambda: deque(maxlen=5))
    kurt_hist = defaultdict(lambda: deque(maxlen=5))
    for ts in sorted(by_ts.keys()):
        for b in sorted(by_ts[ts].keys()):
            vals = by_ts[ts][b]
            rms = sum(v["rms"] for v in vals) / len(vals)
            kurt = max(v["kurtosis"] for v in vals)
            rms_hist[b].append(rms)
            kurt_hist[b].append(kurt)
            events.append(
                {
                    "test_set": test_set,
                    "timestamp": ts,
                    "bearing": b,
                    "rms": round(rms, 6),
                    "kurtosis": round(kurt, 4),
                    "rms_sma5": round(sum(rms_hist[b]) / len(rms_hist[b]), 6),
                    "kurt_sma5": round(sum(kurt_hist[b]) / len(kurt_hist[b]), 4),
                    "skewness": round(sum(v["skewness"] for v in vals) / len(vals), 4),
                    "variance": round(sum(v["variance"] for v in vals) / len(vals), 6),
                    "peak2peak": round(max(v["peak2peak"] for v in vals), 4),
                }
            )
    return events


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--set", choices=["set1", "set2", "set3"], default="set2")
    parser.add_argument("--interval", type=float, default=0.2, help="Seconds between events")
    parser.add_argument("--stride", type=int, default=1, help="Sample every Nth snapshot (e.g. 10 for fast demo)")
    parser.add_argument("--start-pct", type=float, default=0.0, help="Start offset 0.0..0.99 (e.g. 0.85 near fault)")
    parser.add_argument("--max-events", type=int, default=0, help="Optional cap on number of events to send (0 = all)")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "ims-bearing-telemetry"))
    args = parser.parse_args()

    data_dir = os.environ.get("DATA_DIR", "dataset/2_IMS_Bearing/processed_features")
    file_map = {"set1": "test1_features.csv", "set2": "test2_features.csv", "set3": "test3_features.csv"}
    csv_path = os.path.join(data_dir, file_map[args.set])

    all_events = load_rows(csv_path, args.set)
    # Group by timestamp (4 bearings per snapshot) so stride/start-pct preserve complete 4-bearing snapshots
    by_snapshot = defaultdict(list)
    for evt in all_events:
        by_snapshot[evt["timestamp"]].append(evt)
    snapshots = list(by_snapshot.values())
    start_idx = max(0, min(len(snapshots) - 1, int(len(snapshots) * args.start_pct)))
    selected = snapshots[start_idx::max(1, args.stride)]
    events = [evt for snap in selected for evt in snap]
    if args.max_events > 0:
        events = events[:args.max_events]

    print(f"[Producer] Loaded {len(events)} events (from {len(all_events)} total, start={args.start_pct:.0%}, stride={args.stride}) in {csv_path}")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"[Producer] Streaming to Kafka topic '{args.topic}' ({args.bootstrap})...")

    try:
        for i, evt in enumerate(events):
            evt["sent_at_ms"] = int(time.time() * 1000)  # unique InfluxDB time per replayed event
            key = f"{evt['test_set']}-B{evt['bearing']}".encode("utf-8")  # keeps each bearing ordered
            producer.send(args.topic, key=key, value=evt)
            if (i + 1) % 4 == 0:
                producer.flush()
            if (i + 1) % 20 == 0 or (i + 1) == len(events):
                print(f"  Sent {i + 1}/{len(events)} | {evt['timestamp']} | B{evt['bearing']} rms={evt['rms']:.4f}")
            time.sleep(args.interval)
        producer.flush()
        print("[Producer] Finished replaying dataset.")
    except KeyboardInterrupt:
        print("\n[Producer] Stopped by user.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
