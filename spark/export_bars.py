#!/usr/bin/env python3
"""
Turns all trades in HDFS into 5-second bars for the price direction study.
One row per exchange, coin and 5 seconds with at least one trade.

  --out       a local CSV file for the models in ml/
  --hdfs-out  saves the processed data in HDFS as Parquet: clean trades and 5-second bars

Usage: spark-submit --py-files batch_ml.py export_bars.py --input <path> [<path> ...] [--out <file.csv.gz>] [--hdfs-out <uri>]
"""
import argparse
import csv
import gzip
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch_ml import SCHEMA, clean

STEP = 5


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", nargs="+", required=True)
    ap.add_argument("--out")
    ap.add_argument("--hdfs-out")
    ap.add_argument("--glob", default="*.txt")
    a = ap.parse_args()
    if not (a.out or a.hdfs_out):
        ap.error("give --out, --hdfs-out or both")

    spark = (SparkSession.builder.appName("Export 5-second bars")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    raw = (spark.read.schema(SCHEMA).option("recursiveFileLookup", "true")
           .option("pathGlobFilter", a.glob).json(a.input))
    usd = F.col("price") * F.col("quantity")
    buy = F.col("side") == "Buy"
    order = F.struct("timestamp", "trade_id")
    trades = clean(raw)
    if a.hdfs_out:
        path = a.hdfs_out + "/clean_trades"
        # one folder per exchange; Parquet is smaller and much faster to read than JSON text
        trades.repartition(2, "source").write.mode("overwrite").partitionBy("source").parquet(path)
        trades = spark.read.parquet(path)
        print(f"[EXPORT] {trades.count():,} clean trades saved to {path}")
    bars = (trades
            .withColumn("t", (F.floor(F.col("timestamp") / (1000 * STEP)) * STEP).cast("long"))
            .groupBy("source", "base", "t")
            .agg(F.min_by("price", order).alias("open"), F.max_by("price", order).alias("close"),
                 F.max("price").alias("high"), F.min("price").alias("low"),
                 F.count("*").alias("trades"), F.sum(buy.cast("long")).alias("buys"),
                 F.sum("quantity").alias("qty"), F.sum(usd).alias("usd"),
                 F.sum(F.when(buy, usd).otherwise(0.0)).alias("buy_usd"), F.max(usd).alias("max_usd"))
            .orderBy("t", "source", "base"))
    if a.hdfs_out:
        path = a.hdfs_out + "/features/bars_5s"
        bars.coalesce(1).write.mode("overwrite").parquet(path)
        bars = spark.read.parquet(path).orderBy("t", "source", "base")
        print(f"[EXPORT] {bars.count():,} five-second bars saved to {path}")
    if not a.out:
        spark.stop()
        return
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    n = 0
    with gzip.open(a.out, "wt", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(bars.columns)
        for row in bars.toLocalIterator():
            w.writerow([format(v, ".10g") if isinstance(v, float) else v for v in row])
            n += 1
    if n == 0:
        raise SystemExit("[EXPORT] No trades found.")
    print(f"[EXPORT] {n:,} bars written to {a.out}")
    spark.stop()


if __name__ == "__main__":
    main()
