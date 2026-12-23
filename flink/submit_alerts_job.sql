-- Speed layer, second Flink job: event detection. Independent of the spread job.
--   large_trade  a trade in the top 1% by USD value for its exchange (levels from the Spark job)
--   price_move   a coin's price range within one minute is above 20 bps (0.20%)
--   price_gap    the Kraken-Bybit gap is above 20 bps in either direction (normal is about 8)
--   plus the average gap over the last 5 one-minute results

SET 'execution.runtime-mode' = 'streaming';
SET 'pipeline.name' = 'Crypto Alerts';
SET 'parallelism.default' = '1';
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
    'properties.group.id' = 'flink-alerts',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE gaps (
    window_end TIMESTAMP(3),
    base STRING,
    spread_bps DOUBLE,
    proctime AS PROCTIME()
) WITH (
    'connector' = 'kafka',
    'topic' = 'flink-spread-1m',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-alerts-gap',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE alerts (
    window_end TIMESTAMP(3),
    kind STRING,
    `source` STRING,
    base STRING,
    side STRING,
    amount DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'flink-alerts',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
);

CREATE TABLE gap_avg (
    window_end TIMESTAMP(3),
    base STRING,
    spread_bps_avg5 DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'flink-gap-avg',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
);

CREATE TEMPORARY VIEW minute_range AS
SELECT TUMBLE_END(proctime, INTERVAL '1' MINUTE) AS window_end, `source`, base, MAX(price) AS high, MIN(price) AS low
FROM trades
WHERE price > 0
GROUP BY TUMBLE(proctime, INTERVAL '1' MINUTE), `source`, base;

EXECUTE STATEMENT SET
BEGIN
INSERT INTO alerts
SELECT CAST(proctime AS TIMESTAMP(3)), 'large_trade', `source`, base, side, price * quantity
FROM trades
WHERE (`source` = 'bybit' AND price * quantity >= 4898)
   OR (`source` = 'kraken' AND price * quantity >= 23698);

INSERT INTO alerts
SELECT CAST(window_end AS TIMESTAMP(3)), 'price_move', `source`, base, CAST(NULL AS STRING), (high / low - 1) * 10000
FROM minute_range
WHERE (high / low - 1) * 10000 >= 20;

INSERT INTO alerts
SELECT window_end, 'price_gap', 'both', base, CAST(NULL AS STRING), spread_bps
FROM gaps
WHERE ABS(spread_bps) >= 20;

INSERT INTO gap_avg
SELECT window_end, base,
       AVG(spread_bps) OVER (PARTITION BY base ORDER BY proctime ROWS BETWEEN 4 PRECEDING AND CURRENT ROW)
FROM gaps;
END;
