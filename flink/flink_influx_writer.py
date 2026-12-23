#!/usr/bin/env python3
"""Copies results into InfluxDB for Grafana:
  speed layer: the Flink job's output topics in Kafka, continuously
  batch layer: ml_results.json from the Spark job, whenever it changes

Safe to restart: a window written twice has the same tags and time, so InfluxDB overwrites it.
"""
import json
import os
import time
from datetime import datetime, timedelta, timezone

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from kafka import KafkaConsumer

MEASUREMENT = {"flink-metrics-10s": "flink_metrics", "flink-spread-1m": "flink_spread",
               "flink-alerts": "flink_alerts", "flink-gap-avg": "flink_gap_avg"}
TAGS = ("source", "base", "kind")
ALERT_TEXT = {
    "large_trade": lambda r: f"Large {'buy' if r['side'] == 'Buy' else 'sell'}: ${r['amount']:,.0f}",
    "price_move": lambda r: f"Moved {r['amount'] / 100:.2f}% within a minute",
    "price_gap": lambda r: f"Kraken {abs(r['amount']) / 100:.2f}% {'cheaper' if r['amount'] < 0 else 'more expensive'} than Bybit",
}
BATCH_FILE = os.getenv("BATCH_FILE", "/batch/ml_results.json")
TASK_NAMES = {"spread": "Price gap widens", "direction": "Price goes up",
              "volatility": "High volatility", "volume": "Traded volume"}


def to_point(topic, row, offset=0):
    p = Point(MEASUREMENT[topic])
    for k, v in row.items():
        if k in ("window_end", "side") or v is None:
            continue
        p = p.tag(k, v) if k in TAGS else p.field(k, float(v))
    when = datetime.fromisoformat(row["window_end"].replace("Z", "")).replace(tzinfo=timezone.utc)
    if topic == "flink-alerts":
        p = p.field("message", ALERT_TEXT[row["kind"]](row))
        # keeps alerts apart when several happen in the same millisecond
        when += timedelta(microseconds=offset % 1000)
    return p.time(when, WritePrecision.US)


def prediction_points(predictions):
    """Predicted and actual USD volume for each minute of the test period."""
    return [Point("batch_pred").tag("source", source).tag("base", base)
            .field("actual", float(actual)).field("predicted", float(predicted)).time(int(minute), WritePrecision.S)
            for source, rows in predictions.items() for minute, base, actual, predicted in rows]


def batch_points(results, when):
    """Spark results as points. Everything from one run has the same time."""
    points = []
    ok = [r for r in results["results"] if r["status"] == "ok"]
    rank = {"yes": 0, "unclear": 1, "no": 2}
    for i, r in enumerate(sorted(ok, key=lambda r: (rank[r["beats_baseline"]], -r["gain"]))):
        best = next(a for a in r["algorithms"] if a["algorithm"] == r["chosen"])
        if r["type"] == "classification":
            model, base = f"{best['accuracy']:.1%} correct", f"{r['baseline']:.1%} correct"
        else:
            model, base = f"error {best['rmse']:.2f}", f"error {r['baseline']:.2f}"
        exchange = "Both" if "+" in r["source"] else r["source"].capitalize()
        fields = {"task": TASK_NAMES.get(r["task"], r["task"]), "exchange": exchange, "algorithm": r["chosen"],
                  "model": model, "baseline": base, "beats": r["beats_baseline"], "order": str(i)}
        p = Point("batch_ml").tag("row", f"{r['task']}_{r['source']}")
        for k, v in fields.items():
            p = p.field(k, v)
        points.append(p.time(when, WritePrecision.S))
    for g in results["summary"]["spread"]:
        points.append(Point("batch_gap").tag("base", g["base"]).field("mean", float(g["mean"]))
                      .field("mean_abs", float(g["mean_abs"])).time(when, WritePrecision.S))
    corr = results["analysis"].get("correlation")
    for coin in (corr["coins"] if corr else []):
        p = Point("batch_corr").tag("base", coin)
        for other, v in corr["matrix"][coin].items():
            if v is not None:
                p = p.field(other, float(v))
        points.append(p.time(when, WritePrecision.S))
    for q in results["analysis"].get("quality", {}).get("sources", []):
        p = Point("batch_quality").tag("source", q["source"])
        for k in ("rows", "missing", "invalid", "duplicates", "kept"):
            p = p.field(k, float(q[k]))
        points.append(p.field("coverage", q["active_minutes"] / q["span_minutes"]).time(when, WritePrecision.S))
    for h in results["analysis"]["hours"]:
        p = Point("batch_hour").tag("h", f"{h['hour']:02d}").field("hour", f"{h['hour']:02d}:00")
        for s in ("bybit", "kraken"):
            p = p.field(s, float(h[f"{s}_usd"] or 0))
        points.append(p.time(when, WritePrecision.S))
    return points


def main():
    org, bucket = os.environ["INFLUX_ORG"], os.environ["INFLUX_BUCKET"]
    client = InfluxDBClient(url=os.environ["INFLUX_URL"], token=os.environ["INFLUX_TOKEN"], org=org)
    api = client.write_api(write_options=SYNCHRONOUS)
    while True:
        try:
            consumer = KafkaConsumer(
                *MEASUREMENT, bootstrap_servers=os.getenv("KAFKA_BROKER", "kafka:9092"),
                group_id="flink-influx-writer", auto_offset_reset="earliest", enable_auto_commit=False)
            break
        except Exception as e:
            print(f"[Writer] Kafka not ready ({type(e).__name__}), retrying in 3s", flush=True)
            time.sleep(3)
    print("[Writer] Waiting for Flink results...", flush=True)

    loaded = None
    while True:
        try:
            changed = int(os.path.getmtime(BATCH_FILE))
            if changed != loaded:
                with open(BATCH_FILE, encoding="utf-8") as f:
                    rows = batch_points(json.load(f), changed)
                pred_file = os.path.join(os.path.dirname(BATCH_FILE), "predictions.json")
                if os.path.exists(pred_file):
                    with open(pred_file, encoding="utf-8") as f:
                        rows += prediction_points(json.load(f))
                for i in range(0, len(rows), 1000):
                    api.write(bucket=bucket, org=org, record=rows[i:i + 1000])
                loaded = changed
                print(f"[Writer] Loaded {len(rows)} Spark results into InfluxDB", flush=True)
        except FileNotFoundError:
            pass                     # Spark has not run yet
        except Exception as e:
            print(f"[Writer] Could not load Spark results: {e}; trying again", flush=True)

        batches = consumer.poll(timeout_ms=1000)
        points = []
        for tp, msgs in batches.items():
            for m in msgs:
                try:
                    points.append(to_point(tp.topic, json.loads(m.value), m.offset))
                except (ValueError, KeyError, TypeError) as e:
                    print(f"[Writer] Skipped a bad message: {e}", flush=True)
        if not points:
            continue
        while True:          # keep the batch until InfluxDB accepts it
            try:
                api.write(bucket=bucket, org=org, record=points)
                break
            except Exception as e:
                print(f"[Writer] InfluxDB write failed: {e}; retrying in 5s", flush=True)
                time.sleep(5)
        consumer.commit()
        print(f"[Writer] Wrote {len(points)} rows to InfluxDB", flush=True)


if __name__ == "__main__":
    main()
