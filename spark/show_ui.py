#!/usr/bin/env python3
"""
Keeps the Spark web page open for a demo: http://localhost:4040

Spark shows this page only while a job runs. This small job only READS the clean trades in HDFS,
answers four simple questions, and then waits. It changes nothing and stops by itself.

Usage: spark-submit show_ui.py --input <parquet folder> [--minutes 120]
"""
import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--minutes", type=float, default=120)
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("Kraken vs Bybit: Spark demo")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    usd = F.col("price") * F.col("quantity")
    trades = spark.read.parquet(a.input).select("source", "base", "price", "quantity", "side", "timestamp").cache()

    questions = [
        ("1. How many clean trades does each exchange have?",
         trades.groupBy("source").count()),
        ("2. How much money is traded for each coin?",
         trades.groupBy("base", "source").agg(F.round(F.sum(usd)).alias("usd")).orderBy(F.desc("usd"))),
        ("3. What is the average trade size?",
         trades.groupBy("source").agg(F.round(F.avg(usd), 2).alias("average_usd"))),
        ("4. Which hours are the busiest (Cairo time)?",
         trades.withColumn("hour", (F.floor(F.col("timestamp") / 3600000) + 2) % 24)
         .groupBy("hour", "source").count().orderBy(F.desc("count"))),
    ]
    for text, answer in questions:
        spark.sparkContext.setJobDescription(text)      # this name is shown on the Spark page
        print(text, flush=True)
        answer.show(12, truncate=False)

    print(f"READY: open http://localhost:4040 (it closes by itself after {a.minutes:g} minutes)", flush=True)
    time.sleep(a.minutes * 60)
    spark.stop()


if __name__ == "__main__":
    main()
