# Kraken vs Bybit: Crypto Price Comparison

A Lambda architecture that collects live trades for six coins (BTC, ETH, SOL, XRP, ADA, DOGE) from two exchanges, compares them in real time, and trains machine learning models on the stored history.

**Course:** Big Data, university project, December 2026

![Architecture](docs/architecture.png)

**Presentation:** [`presentation/index.html`](presentation/index.html). Download the `presentation` folder and open the file in a browser; the arrow keys change slides.

## Questions

1. How different are prices on the two exchanges, and does one move first?
2. Can the next minute be predicted from the trades so far?
3. Does the busier exchange (Bybit) give better predictions?

## How it works

| Layer | Path | What it does |
|---|---|---|
| Ingestion | WebSocket → Python producers → Kafka | Puts both exchanges into one JSON format, one topic each |
| Speed | Kafka → Flink → InfluxDB → Grafana | Metrics every 10 seconds, price gap every minute, live alerts |
| Batch | Kafka → Flume → HDFS → Spark | Stores all trades, cleans them, builds one-minute features, trains models |
| Serving | InfluxDB + Grafana | Shows live Flink results and Spark results side by side |

**Why Python producers?** Flume has no built-in WebSocket source. Python handles the subscription, reconnecting and the common format.

**What does Flink detect?** A second Flink job flags trades in the top 1% by value, coins that move more than 0.20% within a minute, and price gaps above 0.20%. It also keeps the average gap of the last five minutes.

**Why Kafka between Flink and InfluxDB?** The Flink jobs write their results to Kafka topics, and a small Python service (`flink/flink_influx_writer.py`) copies them to InfluxDB. The same service loads the Spark results. If InfluxDB stops, the results wait in Kafka. An optional version, `flink/pyflink_direct.py`, skips this step and writes straight to InfluxDB (shown in the diagram).

### Versions used in the run

| Tool | Version | Tool | Version |
|---|---|---|---|
| Kafka (KRaft, one broker) | 3.8.0 | Flink | 1.20.3 |
| Flume | 1.11.0 | Spark + MLlib | 3.3.0 |
| Hadoop HDFS | 3.2.1 | InfluxDB | 2.7 |
| Python producers | 3.12 | Grafana | 10.4.0 |

## Project flow in screenshots

Taken on 23 December 2026 while the pipeline was running, in the order the data moves: first the live path, then the batch path.

**1. Producers to Kafka.** Each exchange has its own topic. The `flink-*` topics hold the results of the two Flink jobs that go through Kafka.

![Kafka topics](docs/SCREENSHOTS/01_kafka_topics.png)

**2. Live trades in Kafka.** Bybit trades arriving, with the coin as the key.

![Live Bybit trades in Kafka](docs/SCREENSHOTS/02_kafka_live_trades.png)

**3. Speed layer: Flink.** The streaming job reads the trades, calculates the metrics, price gap and alerts, and here writes them straight to InfluxDB.

![Flink job](docs/SCREENSHOTS/03_flink_job.png)

**4. InfluxDB.** The `crypto-realtime` bucket stores the live results and the Spark results.

![InfluxDB buckets](docs/SCREENSHOTS/14_influxdb_buckets.jpg)

**5. Grafana: which exchange is busier?**

![Grafana overview](docs/SCREENSHOTS/08_grafana_overview.jpg)

**6. Grafana: where is a coin cheaper?**

![Grafana price gap](docs/SCREENSHOTS/09_grafana_price_gap.jpg)

**7. Grafana: alerts.** Large trades and sharp price moves found by Flink.

![Grafana alerts](docs/SCREENSHOTS/10_grafana_alerts.jpg)

**8. Grafana: inside Kraken and Bybit.**

![Grafana Kraken](docs/SCREENSHOTS/11_grafana_kraken.jpg)

![Grafana Bybit](docs/SCREENSHOTS/12_grafana_bybit.jpg)

**9. Batch layer: Flume.** Flume has no web page, so this is its consumer group in Kafka UI: 14 trades behind, which means it keeps up.

![Flume consumer group](docs/SCREENSHOTS/04_flume_consumer.png)

**10. HDFS.** Raw trades (`trades`, `history`), processed data (`batch`), models (`ml`) and one folder per Airflow run (`runs`).

![HDFS folders](docs/SCREENSHOTS/05_hdfs_folders.png)

**11. Airflow.** All six steps of the batch workflow finished successfully.

![Airflow workflow](docs/SCREENSHOTS/15_airflow_workflow.jpg)

**12. Spark.** The feature and machine learning job, started by Airflow.

![Spark jobs](docs/SCREENSHOTS/06_spark_jobs.png)

**13. Results of one full run, saved in HDFS.**

![Output of one run in HDFS](docs/SCREENSHOTS/07_hdfs_run_output.png)

**14. Grafana: machine learning results.** This page shows the earlier run (12 to 16 December).

![Grafana machine learning](docs/SCREENSHOTS/13_grafana_ml.jpg)

## Results

The newest scores are in [Latest run: 23 December](#latest-run-23-december-with-airflow). The sections before it describe the earlier runs.

### Data

| | Bybit | Kraken |
|---|---|---|
| Trades after cleaning | 1,815,757 | 303,083 |
| Trades per active minute | 982 | 190 |
| Typical (median) trade | $106 | $35 |
| Share of volume from the top 1% of trades | 21% | 34% |

Spark read 3,295,311 rows and kept 2,118,840. It removed 1,140,591 duplicates, which are expected because HDFS holds both the live copy and a full re-read of Kafka, and 35,880 Kraken rows with missing values.

The data runs from 12 Dec 20:17 to 15 Dec 21:37 UTC. Collection was not continuous: trades cover about 42% of the minutes in that period, and the longest break was 18 hours.

### Price gap

- Kraken was on average **8.1 to 8.8 basis points (about 0.08%) cheaper** than Bybit, for all six coins.
- Kraken prices are in USD and Bybit prices in USDT, so part of this gap is the USD/USDT rate. Fees are not included, so it is not a profit estimate.
- Prices on both exchanges move mostly **at the same moment** (correlation of 5-second changes: 0.76 for BTC, 0.27 for ADA). Bybit leads very slightly, but Kraken trades less often, which alone can cause that effect.
- Coins move together: the strongest pair is BTC and ETH (0.90 for one-minute changes).

### Predicting the next minute

Seven tasks, three algorithms each, 21 models. Data is split by time: 70% training, 10% validation, 20% test. The algorithm was chosen on the validation period, and the scores below are from the later test period.

| Prediction | Exchange | Chosen algorithm | Model | Simple guess | Better? |
|---|---|---|---|---|---|
| Traded volume | Kraken | Linear Regression | RMSE 1.56 | RMSE 2.00 | **Yes** (22% lower) |
| Traded volume | Bybit | Random Forest | RMSE 1.35 | RMSE 1.71 | **Yes** (21% lower) |
| Price goes up | Bybit | Logistic Regression | 50.6% | 51.7% | No |
| Price goes up | Kraken | Logistic Regression | 50.2% | 52.0% | No |
| High volatility | Kraken | Logistic Regression | 74.5% | 76.3% | No |
| High volatility | Bybit | Random Forest | 77.1% | 80.9% | No |
| Price gap widens | Both | Logistic Regression | 63.5% | 68.4% | No |

Volume error is on a log scale. The simple guess is "same as this minute" for volume, the most common answer for direction and volatility, and for the price gap a rule: if the gap is above its 5-minute average, it will narrow.

**What we learned**

- **Volume was the only useful prediction at this stage.** It beat the simple guess by about 20% on both exchanges, in both runs.
- **Direction was a coin flip with these features.** In the first run Bybit showed a small edge (52.7% against 50.0%). With more data and a later test period it disappeared, so it was probably chance. The next section improves it.
- **A simple rule beat the price gap model twice.** After the first run we gave the model the gap's distance from its 5-minute average, which is what the rule uses. It still lost. The gap simply tends to return to its recent average.
- **High accuracy can mislead.** 77% for volatility looks good, but always giving the most common answer scores 81%.
- **More data did not clearly help.** Bybit has five times more trades per minute, yet the volume models improved on the simple guess by about the same amount on both exchanges.

K-Means also found three kinds of minutes: normal (51%), quiet (36%) and turbulent (13%, with high volume and large price moves).

The first run is kept in `spark/output_first_run`.

### Price direction: advanced and ensemble models

The Spark models saw one exchange in one-minute steps. We rebuilt the features from 5-second bars of **both** exchanges: price changes, buying pressure, BTC and ETH moves, and how far the price is from its normal gap with the other exchange. We then compared six models (Logistic Regression, Extra Trees, LightGBM, XGBoost, CatBoost, Neural Network) and two ensembles (average and stacking).

Models were chosen with walk-forward checks on the older data. The newest data was used once, as the final test:

| Exchange | Chosen model | Accuracy | 95% range | Most common answer | Simple rule |
|---|---|---|---|---|---|
| **Kraken** | Extra Trees | **61.6%** | 58.4% to 66.1% | 52.5% | 58.0% |
| Bybit | Average of six models | 57.8% | 51.8% to 63.5% | 52.6% | 53.1% |

- **Kraken direction can be predicted better than chance.** When the model is at least 60% sure (24% of cases), it is right 66.5% of the time.
- **Bybit is promising but not certain,** because its 95% range includes the most common answer.
- **The features mattered more than the algorithm.** All six models scored within about three points of each other, and stacking did not beat the simpler choices.
- **Why it works:** Kraken trades less often, so its last price lags Bybit and then catches up. This answers question 3 in a way we did not expect: the quieter exchange is easier to predict, with help from the busier one.
- **It is not a trading strategy.** The average move in the predicted direction is about 2 basis points, usually less than the fees, and an old last price cannot always be traded.

These scores use a different test period from the table above, so the two are not directly comparable. Details: [`ml/results/DIRECTION_RESULTS.md`](ml/results/DIRECTION_RESULTS.md)

Full results: [`spark/output/ML_RESULTS.md`](spark/output/ML_RESULTS.md)

### More or less money in the next minute

Here the answer is a percentage, for example "82% more", not an exact amount. Full report: [ACTIVITY_RESULTS.md](ml/results/ACTIVITY_RESULTS.md).

| Exchange | Model | Accuracy | 95% range | Most common answer | Simple rule |
|---|---|---|---|---|---|
| Bybit | Average of 6 models | **71.6%** | 69.3% to 74.4% | 50.8% | 67.5% |
| Kraken | Extra Trees | **67.2%** | 64.7% to 69.0% | 52.6% | 65.5% |

- **The percentage can be trusted.** When the model is at least 80% sure, it is right about 90% of the time on both exchanges.
- **The simple rule is already good:** after an unusually busy minute, less money follows. On Kraken the model is not clearly better than this rule.

### Latest run: 23 December, with Airflow

The sections above describe the earlier runs. On 23 December the full Airflow workflow ran from start to end in about 75 minutes, on more data: **3,683,871 clean trades** (Bybit 3,153,204, Kraken 530,667) from 12 Dec 20:17 to 23 Dec 19:26 UTC. Collection was off for about 6.4 days in between, and the test period includes that break.

**Price direction, 60 seconds ahead**

| Exchange | Chosen model | Accuracy | 95% range | Most common answer | Simple rule | Earlier run |
|---|---|---|---|---|---|---|
| Kraken | Extra Trees | **57.7%** | 54.5% to 60.5% | 50.7% | 56.1% | 61.6% |
| Bybit | LightGBM | **55.3%** | 52.0% to 58.2% | 51.5% | 52.7% | 57.8% |

**Spark models**

| Prediction | Exchange | Chosen algorithm | Model | Simple guess | Better? |
|---|---|---|---|---|---|
| Traded volume | Kraken | Linear Regression | RMSE 1.58 | RMSE 2.07 | **Yes** (24% lower) |
| Traded volume | Bybit | Linear Regression | RMSE 1.25 | RMSE 1.58 | **Yes** (21% lower) |
| High volatility | Bybit | Logistic Regression | 62.5% | 59.6% | **Yes** |
| High volatility | Kraken | Random Forest | 58.6% | 56.8% | Unclear |
| Price goes up | Kraken | Logistic Regression | 52.0% | 50.8% | Unclear |
| Price goes up | Bybit | Gradient Boosted Trees | 51.3% | 51.1% | Unclear |
| Price gap widens | Both | Logistic Regression | 67.4% | 71.5% | No |

"Unclear" means better than the simple guess, but by less than the margin of error.

- **Direction accuracy is lower than before.** Both exchanges still beat the most common answer, but neither is clearly better than the simple rule. The test period is different, so the runs are not directly comparable.
- **Volume is still the most reliable prediction,** more than 20% better than the simple guess on both exchanges.
- **Volatility on Bybit now beats the simple guess.** It did not in the earlier run.
- **Kraken is still cheaper,** by 9.8 to 11.0 basis points on average, depending on the coin.

Full reports: [Spark models](airflow/results/2026-12-23/ML_RESULTS.md), [price direction](airflow/results/2026-12-23/DIRECTION_RESULTS.md)

## How to run

Needs Docker Desktop with about 8 GB of memory, and Windows PowerShell for the helper script.

```powershell
copy .env.example .env                       # then choose your own passwords and token
copy grafana\provisioning\datasources\influxdb.yml.example grafana\provisioning\datasources\influxdb.yml
docker compose up -d --build                 # starts everything
powershell -ExecutionPolicy Bypass -File .\finish_project.ps1 -Step all
```

`finish_project.ps1` shows every step, writes `logs\finish_log.txt` and never deletes data. Useful single steps:

| Step | What it does |
|---|---|
| `-Step check` | Starts stopped containers |
| `-Step flink` | Starts both Flink jobs. **Needed after every restart** |
| `-Step direct` | Optional: Flink writes straight to InfluxDB, without Kafka in between. Go back with `-Step flink` |
| `-Step spark` | Cleans the trades and trains the 21 Spark models |
| `-Step save` | Saves clean trades, results and models in HDFS |
| `-Step verify` | Checks every part and prints OK or PROBLEM |

**Daily batch with Airflow (optional).** It runs the Spark and price direction models once a day, each run in its own HDFS folder, `/crypto/runs/<date_time>`:

```powershell
powershell -ExecutionPolicy Bypass -File .\airflow\start_airflow.ps1
```

Airflow then opens at http://localhost:8085. It controls Docker to start the jobs, so use it only on your own computer.

**Price direction study** (Python 3.11 or newer). A new export contains newer data, so the scores will change:

```powershell
powershell -ExecutionPolicy Bypass -File .\finish_project.ps1 -Step bars
pip install -r ml\requirements.txt
python ml\direction_models.py --bars spark\direction\bars_5s.csv.gz --out ml\results
python ml\activity_models.py --bars spark\direction\bars_5s.csv.gz --out ml\results
```

**Tests** (no Docker needed): `pip install -r tests/requirements.txt`, then `pytest tests`

### Pages

| Page | Address |
|---|---|
| 1. Overview: which exchange is bigger? | http://localhost:3000/d/crypto-bybit-kraken |
| 2. Price gap: where is it cheaper? | http://localhost:3000/d/kraken-bybit-spread |
| 3. Alerts: what unusual things happened? | http://localhost:3000/d/crypto-alerts |
| 4. Kraken: what is happening inside? | http://localhost:3000/d/kraken-institutional |
| 5. Bybit: what is happening inside? | http://localhost:3000/d/bybit-realtime |
| 6. Machine learning: what can we predict? | http://localhost:3000/d/crypto-ml |
| Kafka UI | http://localhost:8090 |
| Flink | http://localhost:8082 |
| HDFS | http://localhost:9870/explorer.html#/crypto |

The Grafana login is set in `.env`.

## What is stored in HDFS

| Folder in `/crypto` | Content |
|---|---|
| `trades` | Raw trades, live from Flume |
| `history` | Raw trades, full copy of Kafka |
| `batch/clean_trades`, `batch/features` | Processed data in Parquet |
| `batch/models`, `batch/results` | Chosen Spark models and reports |
| `ml/price_direction` | Price direction models, predictions and report |

## Project structure

```
BigDataP/
├── docker-compose.yml          everything except Airflow
├── .env.example                settings; copy to .env
├── finish_project.ps1          runs and checks the pipeline
├── producers/                  WebSocket to Kafka, one producer per exchange
├── flume/
│   ├── agent2.conf             Kafka to HDFS, all the time
│   └── agent-backfill.conf     Kafka to HDFS, everything from the beginning
├── flink/
│   ├── pyflink_jobs.py         both Flink jobs in Python
│   ├── pyflink_direct.py       optional: one job that writes straight to InfluxDB
│   ├── submit_*_job.sql        the same jobs in SQL, used as a fallback
│   └── flink_influx_writer.py  Flink and Spark results to InfluxDB
├── spark/
│   ├── batch_ml.py             cleaning, features, analysis and 21 models
│   ├── export_bars.py          5-second bars and clean trades
│   ├── output/                 final results
│   └── output_first_run/       first results, kept for comparison
├── ml/
│   ├── direction_features.py   price direction features
│   ├── direction_models.py     six models, two ensembles, final test
│   ├── activity_models.py      more or less money next minute, in percent
│   └── results/                report, predictions and models
├── airflow/                    optional daily run of the batch tasks
│   └── results/                reports of the 23 December run
├── grafana/                    dashboards and data source
├── tests/                      tests for the Python parts
├── presentation/               slides as a web page
└── docs/                       architecture diagram and screenshots
```

## Limits

- One Kafka broker and one HDFS DataNode, so there is no protection if a machine fails.
- Before 16 December, Flume wrote thousands of very small files, because HDFS wanted three copies and there is one DataNode. `minBlockReplicas = 1` fixes this for new files.
- Flume uses a memory channel, so trades in memory can be lost if it crashes.
- The data covers only a few days with long breaks: three days for the earlier results, and one break of about 6.4 days in the 23 December run. Results may differ in other market conditions.
- Coins move together, so the real margin of error is larger than a standard test suggests.
- The results above were produced with HDFS and Spark containers from the course setup. `docker-compose.yml` now includes the same versions, but a first start on a new computer has not been tested yet.

## Future work

- **Flume file channel** instead of memory, so waiting trades survive a crash.
- **Event time in Flink,** so late trades are counted in the minute they happened.
- **Parquet for raw trades too.** Clean trades already use it; the raw files are still JSON text.
