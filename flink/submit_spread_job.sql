-- Speed layer: one real Flink job, both exchanges.
--   1) per-coin metrics every 10 seconds  -> Kafka topic flink-metrics-10s
--   2) Kraken vs Bybit price gap, 1 minute -> Kafka topic flink-spread-1m
-- flink_influx_writer.py copies both topics into InfluxDB for Grafana.

SET 'execution.runtime-mode' = 'streaming';
SET 'pipeline.name' = 'Kraken vs Bybit Spread and Metrics';
SET 'parallelism.default' = '2';
SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '30s';

CREATE TABLE trades (
    `source` STRING,
    `base` STRING,
    `price` DOUBLE,
    `quantity` DOUBLE,
    `side` STRING,
    proctime AS PROCTIME()
) WITH (
    'connector' = 'kafka',
    'topic' = 'crypto-trades-bybit;crypto-trades-kraken',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-spread',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE metrics_10s (
    window_end TIMESTAMP(3),
    `source` STRING,
    base STRING,
    trade_count BIGINT,
    usd_volume DOUBLE,
    avg_price DOUBLE,
    min_price DOUBLE,
    max_price DOUBLE,
    buy_ratio DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'flink-metrics-10s',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
);

CREATE TABLE spread_1m (
    window_end TIMESTAMP(3),
    base STRING,
    kraken_price DOUBLE,
    bybit_price DOUBLE,
    spread_usd DOUBLE,
    spread_bps DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'flink-spread-1m',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
);

-- Average price per exchange is volume-weighted. A minute counts only if both exchanges traded.
CREATE TEMPORARY VIEW minute_prices AS
SELECT
    TUMBLE_END(proctime, INTERVAL '1' MINUTE) AS window_end,
    base,
    SUM(CASE WHEN `source` = 'kraken' THEN price * quantity ELSE 0 END) AS k_usd,
    SUM(CASE WHEN `source` = 'kraken' THEN quantity ELSE 0 END) AS k_qty,
    SUM(CASE WHEN `source` = 'bybit' THEN price * quantity ELSE 0 END) AS b_usd,
    SUM(CASE WHEN `source` = 'bybit' THEN quantity ELSE 0 END) AS b_qty
FROM trades
WHERE price > 0 AND quantity > 0
GROUP BY TUMBLE(proctime, INTERVAL '1' MINUTE), base;

EXECUTE STATEMENT SET
BEGIN
INSERT INTO metrics_10s
SELECT
    CAST(TUMBLE_END(proctime, INTERVAL '10' SECOND) AS TIMESTAMP(3)),
    `source`,
    base,
    COUNT(*),
    SUM(price * quantity),
    SUM(price * quantity) / SUM(quantity),
    MIN(price),
    MAX(price),
    AVG(CASE WHEN side = 'Buy' THEN CAST(1 AS DOUBLE) ELSE CAST(0 AS DOUBLE) END)
FROM trades
WHERE price > 0 AND quantity > 0
GROUP BY TUMBLE(proctime, INTERVAL '10' SECOND), `source`, base;

INSERT INTO spread_1m
SELECT
    CAST(window_end AS TIMESTAMP(3)),
    base,
    k_usd / k_qty,
    b_usd / b_qty,
    k_usd / k_qty - b_usd / b_qty,
    ((k_usd / k_qty) / (b_usd / b_qty) - 1) * 10000
FROM minute_prices
WHERE k_qty > 0 AND b_qty > 0;
END;
