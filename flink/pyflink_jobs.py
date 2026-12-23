#!/usr/bin/env python3
"""
Speed layer in Python (PyFlink Table API). Two jobs in one file:

  spread   per-coin metrics every 10 seconds, and the Kraken-Bybit price gap every minute
  alerts   large trades, sharp price moves, unusual gaps, and the 5-minute average gap

Results go to Kafka topics. flink_influx_writer.py copies them to InfluxDB for Grafana.

Run on the cluster:  flink run -d -pyclientexec python3 -py pyflink_jobs.py spread
"""
import sys

from pyflink.table import (DataTypes, EnvironmentSettings, FormatDescriptor, Schema,
                           TableDescriptor, TableEnvironment)
from pyflink.table.expressions import CURRENT_ROW, col, if_then_else, lit, null_of, row_interval
from pyflink.table.window import Over, Tumble

KAFKA = "kafka:9092"
TRADES = "crypto-trades-bybit;crypto-trades-kraken"

# The top 1% of trades by USD value on each exchange (measured by the Spark job)
LARGE_TRADE_USD = {"bybit": 4898.0, "kraken": 23698.0}
ALERT_BPS = 20.0          # 20 basis points = 0.20%; the normal gap is about 8

STRING, DOUBLE, BIGINT = DataTypes.STRING(), DataTypes.DOUBLE(), DataTypes.BIGINT()
TIME = DataTypes.TIMESTAMP(3)


def kafka_source(env, name, topic, group, columns):
    """Register a Kafka topic as an input table, with a processing-time column."""
    schema = Schema.new_builder()
    for column, data_type in columns:
        schema = schema.column(column, data_type)
    schema = schema.column_by_expression("proctime", "PROCTIME()").build()
    env.create_temporary_table(name, TableDescriptor.for_connector("kafka")
                               .schema(schema)
                               .option("topic", topic)
                               .option("properties.bootstrap.servers", KAFKA)
                               .option("properties.group.id", group)
                               .option("scan.startup.mode", "latest-offset")
                               .format(FormatDescriptor.for_format("json")
                                       .option("ignore-parse-errors", "true").build())
                               .build())
    return env.from_path(name)


def kafka_sink(env, name, topic, columns):
    """Register a Kafka topic as an output table."""
    schema = Schema.new_builder()
    for column, data_type in columns:
        schema = schema.column(column, data_type)
    env.create_temporary_table(name, TableDescriptor.for_connector("kafka")
                               .schema(schema.build())
                               .option("topic", topic)
                               .option("properties.bootstrap.servers", KAFKA)
                               .format("json")
                               .build())


def read_trades(env, group):
    trades = kafka_source(env, "trades", TRADES, group, [
        ("source", STRING), ("base", STRING), ("price", DOUBLE), ("quantity", DOUBLE), ("side", STRING)])
    return trades.filter((col("price") > 0) & (col("quantity") > 0))


def metrics_10s(trades):
    """Activity of each coin on each exchange, every 10 seconds."""
    usd = col("price") * col("quantity")
    is_buy = if_then_else(col("side") == "Buy", lit(1.0).cast(DOUBLE), lit(0.0).cast(DOUBLE))
    return (trades
            .window(Tumble.over(lit(10).seconds).on(col("proctime")).alias("w"))
            .group_by(col("w"), col("source"), col("base"))
            .select(col("w").end.cast(TIME).alias("window_end"),
                    col("source"),
                    col("base"),
                    col("price").count.alias("trade_count"),
                    usd.sum.alias("usd_volume"),
                    (usd.sum / col("quantity").sum).alias("avg_price"),
                    col("price").min.alias("min_price"),
                    col("price").max.alias("max_price"),
                    is_buy.avg.alias("buy_ratio")))


def spread_1m(trades):
    """Volume-weighted price on each exchange every minute, and the gap between them."""
    def only(exchange, value):
        return if_then_else(col("source") == exchange, value, lit(0.0).cast(DOUBLE))

    usd = col("price") * col("quantity")
    minute = (trades
              .window(Tumble.over(lit(1).minutes).on(col("proctime")).alias("w"))
              .group_by(col("w"), col("base"))
              .select(col("w").end.cast(TIME).alias("window_end"),
                      col("base"),
                      only("kraken", usd).sum.alias("k_usd"),
                      only("kraken", col("quantity")).sum.alias("k_qty"),
                      only("bybit", usd).sum.alias("b_usd"),
                      only("bybit", col("quantity")).sum.alias("b_qty")))
    # a minute counts only if both exchanges traded
    prices = (minute
              .filter((col("k_qty") > 0) & (col("b_qty") > 0))
              .select(col("window_end"), col("base"),
                      (col("k_usd") / col("k_qty")).alias("kraken_price"),
                      (col("b_usd") / col("b_qty")).alias("bybit_price")))
    return prices.select(col("window_end"), col("base"), col("kraken_price"), col("bybit_price"),
                         (col("kraken_price") - col("bybit_price")).alias("spread_usd"),
                         ((col("kraken_price") / col("bybit_price") - 1) * 10000).alias("spread_bps"))


def large_trades(trades):
    usd = col("price") * col("quantity")
    large = (((col("source") == "bybit") & (usd >= LARGE_TRADE_USD["bybit"]))
             | ((col("source") == "kraken") & (usd >= LARGE_TRADE_USD["kraken"])))
    return trades.filter(large).select(
        col("proctime").cast(TIME).alias("window_end"), lit("large_trade").cast(STRING).alias("kind"),
        col("source"), col("base"), col("side"), usd.alias("amount"))


def price_moves(trades):
    """Coins whose price range within one minute is above the alert level."""
    ranges = (trades
              .window(Tumble.over(lit(1).minutes).on(col("proctime")).alias("w"))
              .group_by(col("w"), col("source"), col("base"))
              .select(col("w").end.cast(TIME).alias("window_end"), col("source"), col("base"),
                      ((col("price").max / col("price").min - 1) * 10000).alias("amount")))
    return ranges.filter(col("amount") >= ALERT_BPS).select(
        col("window_end"), lit("price_move").cast(STRING).alias("kind"), col("source"), col("base"),
        null_of(STRING).alias("side"), col("amount"))


def gap_alerts(gaps):
    unusual = (col("spread_bps") >= ALERT_BPS) | (col("spread_bps") <= -ALERT_BPS)
    return gaps.filter(unusual).select(
        col("window_end"), lit("price_gap").cast(STRING).alias("kind"), lit("both").cast(STRING).alias("source"),
        col("base"), null_of(STRING).alias("side"), col("spread_bps").alias("amount"))


def gap_average(gaps):
    """Average of the last five one-minute gaps for each coin."""
    return (gaps
            .over_window(Over.partition_by(col("base")).order_by(col("proctime"))
                         .preceding(row_interval(4)).following(CURRENT_ROW).alias("last5"))
            .select(col("window_end"), col("base"),
                    col("spread_bps").avg.over(col("last5")).alias("spread_bps_avg5")))


def spread_job(env):
    trades = read_trades(env, "flink-spread")
    kafka_sink(env, "metrics_out", "flink-metrics-10s", [
        ("window_end", TIME), ("source", STRING), ("base", STRING), ("trade_count", BIGINT),
        ("usd_volume", DOUBLE), ("avg_price", DOUBLE), ("min_price", DOUBLE), ("max_price", DOUBLE),
        ("buy_ratio", DOUBLE)])
    kafka_sink(env, "spread_out", "flink-spread-1m", [
        ("window_end", TIME), ("base", STRING), ("kraken_price", DOUBLE), ("bybit_price", DOUBLE),
        ("spread_usd", DOUBLE), ("spread_bps", DOUBLE)])
    return (env.create_statement_set()
            .add_insert("metrics_out", metrics_10s(trades))
            .add_insert("spread_out", spread_1m(trades)))


def alerts_job(env):
    trades = read_trades(env, "flink-alerts")
    gaps = kafka_source(env, "gaps", "flink-spread-1m", "flink-alerts-gap", [
        ("window_end", TIME), ("base", STRING), ("spread_bps", DOUBLE)])
    kafka_sink(env, "alerts_out", "flink-alerts", [
        ("window_end", TIME), ("kind", STRING), ("source", STRING), ("base", STRING), ("side", STRING),
        ("amount", DOUBLE)])
    kafka_sink(env, "gap_avg_out", "flink-gap-avg", [
        ("window_end", TIME), ("base", STRING), ("spread_bps_avg5", DOUBLE)])
    return (env.create_statement_set()
            .add_insert("alerts_out", large_trades(trades))
            .add_insert("alerts_out", price_moves(trades))
            .add_insert("alerts_out", gap_alerts(gaps))
            .add_insert("gap_avg_out", gap_average(gaps)))


JOBS = {"spread": ("PyFlink: Kraken vs Bybit Spread and Metrics", "2", spread_job),
        "alerts": ("PyFlink: Crypto Alerts", "1", alerts_job)}


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in JOBS:
        raise SystemExit("Usage: pyflink_jobs.py spread|alerts")
    name, parallelism, build = JOBS[sys.argv[1]]
    env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = env.get_config()
    config.set("pipeline.name", name)
    config.set("parallelism.default", parallelism)
    config.set("table.local-time-zone", "UTC")
    config.set("execution.checkpointing.interval", "30s")
    build(env).execute()
    print(f"Submitted: {name}")


if __name__ == "__main__":
    main()
