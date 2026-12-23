#!/usr/bin/env python3
"""
Speed layer without Kafka in the middle: Flink writes its results straight to InfluxDB.

  trades in Kafka -> this job -> InfluxDB -> Grafana

It computes the same results as the two jobs in pyflink_jobs.py, in one job. Flink 1.20 has no
InfluxDB connector, so InfluxWriter sends each row over HTTP from inside Flink.

Run on the cluster:  finish_project.ps1 -Step direct    (go back with -Step flink)
"""
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from datetime import timezone

from pyflink.table import DataTypes, EnvironmentSettings, ScalarFunction, TableEnvironment
from pyflink.table.expressions import col
from pyflink.table.udf import udf

import pyflink_jobs as jobs

NAME = "PyFlink: Direct to InfluxDB"
TAGS = ("source", "base", "kind")


def alert_text(kind, side, amount):
    if kind == "large_trade":
        return f"Large {'buy' if side == 'Buy' else 'sell'}: ${amount:,.0f}"
    if kind == "price_move":
        return f"Moved {amount / 100:.2f}% within a minute"
    return f"Kraken {abs(amount) / 100:.2f}% {'cheaper' if amount < 0 else 'more expensive'} than Bybit"


def to_line(measurement, row):
    """One result row in InfluxDB line protocol. The same row always gives the same line."""
    tags = "".join(f",{k}={row[k]}" for k in TAGS if row.get(k) is not None)
    fields = [f"{k}={float(v)}" for k, v in row.items()
              if k not in TAGS + ("window_end", "side") and v is not None]
    when = row["window_end"].replace(tzinfo=timezone.utc)
    micros = int(when.timestamp()) * 1_000_000 + when.microsecond
    if "kind" in row:
        fields.append(f'message="{alert_text(row["kind"], row["side"], row["amount"])}"')
        # keeps alerts apart when several happen in the same millisecond
        micros += zlib.crc32(f"{row['side']}{row['amount']}".encode()) % 1000
    return f"{measurement}{tags} {','.join(fields)} {micros}"


class InfluxWriter(ScalarFunction):
    """Writes every row it receives to InfluxDB. If InfluxDB stays away, Flink restarts the job."""

    def __init__(self, measurement, columns, url, token):
        self.measurement, self.columns, self.url, self.token = measurement, columns, url, token

    def is_deterministic(self):
        return False                 # it writes, so Flink must not skip or repeat calls

    def eval(self, *values):
        line = to_line(self.measurement, dict(zip(self.columns, values)))
        request = urllib.request.Request(self.url, data=line.encode(), method="POST",
                                         headers={"Authorization": f"Token {self.token}"})
        for attempt in range(5):
            try:
                with urllib.request.urlopen(request, timeout=10):
                    return True
            except urllib.error.HTTPError as e:
                if e.code < 500 and e.code != 429:        # wrong token or bad data: trying again will not help
                    raise RuntimeError(f"InfluxDB refused the row: HTTP {e.code}") from None
            except OSError:
                pass
            time.sleep(2 * (attempt + 1))
        raise RuntimeError("InfluxDB is not answering")


def build(env, url, token):
    trades = jobs.read_trades(env, "flink-direct")
    spread = jobs.spread_1m(trades)
    # the other version reads the gaps back from Kafka; here they stay inside Flink
    env.create_temporary_view("gap_rows", spread)
    gaps = env.sql_query("SELECT window_end, base, spread_bps, PROCTIME() AS proctime FROM gap_rows")

    env.execute_sql("CREATE TEMPORARY TABLE done (ok BOOLEAN) WITH ('connector' = 'blackhole')")
    statements = env.create_statement_set()
    for measurement, table in [("flink_metrics", jobs.metrics_10s(trades)),
                               ("flink_spread", spread),
                               ("flink_alerts", jobs.large_trades(trades)),
                               ("flink_alerts", jobs.price_moves(trades)),
                               ("flink_alerts", jobs.gap_alerts(gaps)),
                               ("flink_gap_avg", jobs.gap_average(gaps))]:
        columns = table.get_schema().get_field_names()
        write = udf(InfluxWriter(measurement, columns, url, token),
                    result_type=DataTypes.BOOLEAN(), name=f"write_{measurement}")
        statements.add_insert("done", table.select(write(*[col(c) for c in columns]).alias("ok")))
    return statements


def main():
    query = urllib.parse.urlencode({"org": os.environ["INFLUX_ORG"], "bucket": os.environ["INFLUX_BUCKET"],
                                    "precision": "us"})
    env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = env.get_config()
    config.set("pipeline.name", NAME)
    config.set("parallelism.default", "1")
    config.set("table.local-time-zone", "UTC")
    config.set("execution.checkpointing.interval", "30s")
    build(env, f"{os.environ['INFLUX_URL']}/api/v2/write?{query}", os.environ["INFLUX_TOKEN"]).execute()
    print(f"Submitted: {NAME}")


if __name__ == "__main__":
    main()
