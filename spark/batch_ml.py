#!/usr/bin/env python3
"""
Batch layer: HDFS raw trades -> cleaning -> 1-minute features -> MLlib models.

Tasks (all predict the NEXT minute from data known at the end of this minute):
  spread     will the Kraken-Bybit price gap widen?      (one cross-exchange model)
  direction  will the price go up?                       (one model per exchange)
  volatility will volatility be above its usual level?   (one model per exchange)
  volume     how much USD will be traded? (log scale)    (one model per exchange)

Each task is tried with three algorithms. The winner is picked on a validation period,
then every algorithm is scored on a later test period that played no part in the choice.
Split by time, never shuffled: 70% train, 10% validation, 20% test.

Also: K-Means groups of similar minutes, who-moves-first, large trades, activity by hour,
coin correlation, a data quality report, and predicted vs actual volume for the test period.

Usage: spark-submit batch_ml.py --input <path> [<path> ...] --out <local dir> [--hdfs-out <uri>]
"""
import argparse
import json
import math
import os

from pyspark.ml import Pipeline
from pyspark.ml.classification import (GBTClassifier, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                   MulticlassClassificationEvaluator,
                                   ClusteringEvaluator, RegressionEvaluator)
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

SCHEMA = ("source STRING, symbol STRING, base STRING, quote STRING, price DOUBLE, "
          "quantity DOUBLE, side STRING, timestamp BIGINT, trade_id STRING, event_time BIGINT")
MIN_ROWS = int(os.getenv("MIN_ROWS", "60"))  # below this a train or test set is too small to report
SEED = 42


def clean(raw):
    """Drop broken rows, and duplicates (Flume and Kafka deliver at least once)."""
    ok = raw.filter(
        F.col("source").isin("bybit", "kraken")
        & F.col("base").isNotNull() & F.col("trade_id").isNotNull()
        & (F.col("price") > 0) & (F.col("quantity") > 0) & (F.col("timestamp") > 0))
    return ok.dropDuplicates(["source", "symbol", "trade_id"])


def data_quality(raw, trades, bars):
    """What was dropped and why, and how much time the data really covers."""
    bad = (F.col("base").isNull() | F.col("trade_id").isNull() | F.col("timestamp").isNull()
           | F.col("price").isNull() | F.col("quantity").isNull())
    src = F.when(F.col("source").isin("bybit", "kraken"), F.col("source")).otherwise("unreadable")
    r = {x["s"]: x for x in raw.groupBy(src.alias("s")).agg(
        F.count("*").alias("rows"), F.sum(bad.cast("long")).alias("missing"),
        F.sum((~bad & ((F.col("price") <= 0) | (F.col("quantity") <= 0) | (F.col("timestamp") <= 0))).cast("long"))
        .alias("invalid")).collect()}
    kept = {x["source"]: x["count"] for x in trades.groupBy("source").count().collect()}
    w = Window.partitionBy("source").orderBy("minute")
    cover = {x["source"]: x for x in bars.select("source", "minute").distinct()
             .withColumn("gap", (F.col("minute") - F.lag("minute").over(w)) / 60 - 1)
             .groupBy("source").agg(F.count("*").alias("active"),
                                    ((F.max("minute") - F.min("minute")) / 60 + 1).alias("span"),
                                    F.max("gap").alias("longest")).collect()}
    out = [{"source": s, "rows": r[s]["rows"], "missing": r[s]["missing"], "invalid": r[s]["invalid"],
            "duplicates": r[s]["rows"] - r[s]["missing"] - r[s]["invalid"] - kept[s], "kept": kept[s],
            "active_minutes": cover[s]["active"], "span_minutes": int(cover[s]["span"]),
            "longest_gap": int(cover[s]["longest"] or 0)} for s in sorted(kept)]
    return {"sources": out, "unreadable": r["unreadable"]["rows"] if "unreadable" in r else 0}


def minute_bars(trades):
    """One row per exchange, coin and minute."""
    t = trades.withColumn("minute", (F.floor(F.col("timestamp") / 60000) * 60).cast("long"))
    return t.groupBy("source", "base", "minute").agg(
        F.count("*").alias("trades"),
        F.sum(F.col("price") * F.col("quantity")).alias("usd_volume"),
        (F.sum(F.col("price") * F.col("quantity")) / F.sum("quantity")).alias("vwap"),
        F.max_by("price", F.struct("timestamp", "trade_id")).alias("close"),
        ((F.max("price") - F.min("price")) / F.avg("price") * 10000).alias("range_bps"),
        F.avg(F.when(F.col("side") == "Buy", 1.0).otherwise(0.0)).alias("buy_ratio"),
    ).withColumn("log_volume", F.log1p("usd_volume"))


def add_history(df, keys, cols):
    """Lag-1 and 5-minute-mean features. Minutes with no trades are treated as gaps, not skipped."""
    w = Window.partitionBy(*keys).orderBy("minute")
    last5 = w.rangeBetween(-240, 0)
    df = df.withColumn("_prev", F.lag("minute").over(w)).withColumn("_next", F.lead("minute").over(w))
    for c in cols:
        df = (df.withColumn(f"{c}_prev", F.when(F.col("minute") - F.col("_prev") == 60, F.lag(c).over(w)))
                .withColumn(f"{c}_mean5", F.avg(c).over(last5))
                .withColumn(f"{c}_next", F.when(F.col("_next") - F.col("minute") == 60, F.lead(c).over(w))))
    return df


def np_exp(x):
    """Back from log1p(USD) to USD."""
    return max(math.expm1(x), 0.0)


CLASSIFIERS = {
    "Logistic Regression": lambda: LogisticRegression(labelCol="label", regParam=0.01, maxIter=50),
    "Random Forest": lambda: RandomForestClassifier(
        labelCol="label", numTrees=60, maxDepth=5, minInstancesPerNode=5, seed=SEED),
    "Gradient Boosted Trees": lambda: GBTClassifier(
        labelCol="label", maxIter=25, maxDepth=3, stepSize=0.1, minInstancesPerNode=5, seed=SEED),
}
REGRESSORS = {
    "Linear Regression": lambda: LinearRegression(labelCol="label", regParam=0.01),
    "Random Forest": lambda: RandomForestRegressor(
        labelCol="label", numTrees=60, maxDepth=5, minInstancesPerNode=5, seed=SEED),
    "Gradient Boosted Trees": lambda: GBTRegressor(
        labelCol="label", maxIter=25, maxDepth=3, stepSize=0.1, minInstancesPerNode=5, seed=SEED),
}


def pipeline(features, estimator):
    return Pipeline(stages=[
        StringIndexer(inputCol="base", outputCol="base_idx", handleInvalid="keep"),
        OneHotEncoder(inputCol="base_idx", outputCol="base_vec"),
        VectorAssembler(inputCols=features + ["base_vec"], outputCol="features"),
        estimator])


def importances(model, features):
    """Top 5 features: tree importance, or size of the standardised weight for linear models."""
    last = model.stages[-1]
    if hasattr(last, "featureImportances"):
        imp = [float(v) for v in last.featureImportances.toArray()]
    else:
        std = last.summary.predictions.select("features")
        sd = StandardScaler(inputCol="features", outputCol="z").fit(std).std.toArray()
        imp = [abs(float(c)) * float(d) for c, d in zip(last.coefficients.toArray(), sd)]
    total = sum(imp) or 1.0
    pairs = [(f, round(v / total, 4)) for f, v in zip(features, imp)]
    pairs.append(("coin", round(sum(imp[len(features):]) / total, 4)))
    return sorted(pairs, key=lambda p: -p[1])[:5]


def run_task(df, task, source, features, cuts, kind, rule=None):
    """Pick an algorithm on the validation period, then score all of them on the test period.

    rule: column holding a naive guess, used as a baseline.
    Rows whose label minute crosses into the next period are dropped, so nothing leaks.
    """
    val_start, test_start = cuts
    data = df.dropna(subset=features + ["label"]).withColumn("label", F.col("label").cast("double"))
    m = F.col("minute")
    fit = data.filter(m + 60 < val_start).cache()
    val = data.filter((m >= val_start) & (m + 60 < test_start)).cache()
    train = data.filter(m + 60 < test_start).cache()
    test = data.filter(m >= test_start).cache()
    n_train, n_test = train.count(), test.count()
    out = {"task": task, "source": source, "type": kind, "train_rows": n_train, "test_rows": n_test}
    cls = kind == "classification"
    if (n_train < MIN_ROWS or n_test < MIN_ROWS or val.count() < 10
            or (cls and min(x.select("label").distinct().count() for x in (fit, val, test)) < 2)):
        print(f"[ML] {task}/{source}: not enough data (train={n_train}, test={n_test}), skipped")
        return {**out, "status": "not enough data"}, None

    def score(pred, name, col="prediction"):
        if name == "auc":
            return BinaryClassificationEvaluator(labelCol="label").evaluate(pred)
        if cls:
            return MulticlassClassificationEvaluator(labelCol="label", metricName=name).evaluate(pred)
        return RegressionEvaluator(labelCol="label", predictionCol=col, metricName=name).evaluate(pred)

    if cls:
        up = test.agg(F.avg("label")).first()[0]
        base, base_name = max(up, 1 - up), "most common class"     # strictest version: known only afterwards
        if rule:
            r = test.agg(F.avg((F.col("label") == F.col(rule).cast("double")).cast("double"))).first()[0]
            if r > base:
                base, base_name = r, "simple rule"
    else:
        base, base_name = score(test, "rmse", rule), "same as this minute"

    algos, best, kept = [], None, None
    for name, make in (CLASSIFIERS if cls else REGRESSORS).items():
        v = score(pipeline(features, make()).fit(fit).transform(val), "auc" if cls else "rmse")
        model = pipeline(features, make()).fit(train)
        pred = model.transform(test).cache()
        row = {"algorithm": name, "validation": round(v, 4)}
        for k in (("accuracy", "f1", "auc") if cls else ("rmse", "r2")):
            row[k] = round(score(pred, k), 4)
        algos.append(row)
        if best is None or (v > best[0] if cls else v < best[0]):
            best = (v, row, model)
            if not cls:
                kept = [[r["minute"] + 60, r["base"], float(np_exp(r["label"])), float(np_exp(r["prediction"]))]
                        for r in pred.select("minute", "base", "label", "prediction").collect()]
        pred.unpersist()
    for x in (fit, val, train, test):
        x.unpersist()

    chosen, model = best[1], best[2]
    if cls:
        gain = chosen["accuracy"] - base
        margin = 2 * (chosen["accuracy"] * (1 - chosen["accuracy"]) / n_test) ** 0.5
    else:
        gain, margin = 1 - chosen["rmse"] / base, 0.05
    verdict = "yes" if gain > margin else "unclear" if gain > 0 else "no"
    return {**out, "status": "ok", "baseline": round(base, 4), "baseline_name": base_name,
            "chosen": chosen["algorithm"], "gain": round(gain, 4), "beats_baseline": verdict,
            "algorithms": algos, "top_features": importances(model, features)}, (model, kept)


def minute_groups(feats):
    """K-Means on minutes. Values are compared with each coin's and exchange's own normal level."""
    cols = {"log_volume": "volume", "range_bps": "price range", "log_trades": "trades",
            "abs_ret": "price move", "imbalance": "one-sidedness"}
    w = Window.partitionBy("source", "base")
    d = (feats.withColumn("log_trades", F.log1p("trades")).withColumn("abs_ret", F.abs("ret_1"))
         .withColumn("imbalance", F.abs(F.col("buy_ratio") - 0.5) * 2).dropna(subset=list(cols)))
    for c in cols:
        sd = F.stddev(c).over(w)
        # capped at 5 so one extreme minute cannot become a group on its own
        d = d.withColumn("z_" + c, F.when(sd > 0, F.greatest(F.lit(-5.0), F.least(
            F.lit(5.0), (F.col(c) - F.avg(c).over(w)) / sd))).otherwise(0.0))
    d = d.dropna(subset=["z_" + c for c in cols])
    d = VectorAssembler(inputCols=["z_" + c for c in cols], outputCol="features").transform(d).cache()
    n = d.count()
    if n < MIN_ROWS:
        return None
    best = None
    for k in (3, 4, 5):
        pred = KMeans(k=k, seed=SEED).fit(d).transform(d)
        sil = ClusteringEvaluator().evaluate(pred)
        if best is None or sil > best[0]:
            best = (sil, k, pred)
    sil, k, pred = best
    rows = pred.groupBy("prediction").agg(
        F.count("*").alias("n"), *[F.avg("z_" + c).alias(c) for c in cols],
        F.avg((F.col("source") == "kraken").cast("double")).alias("kraken")).orderBy(F.desc("n")).collect()
    return {"k": k, "silhouette": round(sil, 3), "labels": list(cols.values()),
            "groups": [{"share": r["n"] / n, "kraken": r["kraken"], "z": [r[c] for c in cols]} for r in rows]}


def who_moves_first(trades, step=5, max_lag=6):
    """Correlation of 5-second price changes, with one exchange shifted in time."""
    t = trades.withColumn("t", (F.floor(F.col("timestamp") / (1000 * step)) * step).cast("long"))
    px = (t.groupBy("base", "t").pivot("source", ["bybit", "kraken"])
          .agg(F.max_by("price", F.struct("timestamp", "trade_id"))))
    grid = (px.groupBy("base").agg(F.min("t").alias("a"), F.max("t").alias("z"))
            .select("base", F.explode(F.sequence("a", "z", F.lit(step).cast("long"))).alias("t")))
    recent = Window.partitionBy("base").orderBy("t").rangeBetween(-60, 0)   # older prices count as missing
    w = Window.partitionBy("base").orderBy("t")
    d = grid.join(px, ["base", "t"], "left")
    for s in ("bybit", "kraken"):
        d = d.withColumn(s, F.last(s, ignorenulls=True).over(recent))
        d = d.withColumn("r_" + s, F.log(F.col(s) / F.lag(s).over(w)))
    lags = range(-max_lag, max_lag + 1)
    # positive lag: Bybit moves first, Kraken follows that many steps later
    d = d.select("base", "r_bybit", *[F.lead("r_kraken", i).over(w).alias(f"k{i + max_lag}") for i in lags])
    d = d.dropna().cache()
    out = []
    for r in d.groupBy("base").agg(F.count("*").alias("n"), *[
            F.corr("r_bybit", f"k{i + max_lag}").alias(f"c{i + max_lag}") for i in lags]).orderBy("base").collect():
        c = {i * step: r[f"c{i + max_lag}"] for i in lags}
        c = {i: v for i, v in c.items() if v is not None and v == v}
        if r["n"] >= 200 and c:
            top = max(c, key=lambda i: c[i])
            out.append({"base": r["base"], "n": r["n"], "lag": top, "corr": c[top], "same_time": c.get(0),
                        "bybit_first": sum(v for i, v in c.items() if i > 0) / max_lag,
                        "kraken_first": sum(v for i, v in c.items() if i < 0) / max_lag})
    return out


def coin_correlation(feats, source="bybit"):
    """Correlation of one-minute price changes between coins."""
    coins = [r["base"] for r in feats.filter(F.col("source") == source).select("base").distinct().orderBy("base").collect()]
    wide = (feats.filter((F.col("source") == source) & F.col("ret_1").isNotNull())
            .groupBy("minute").pivot("base", coins).agg(F.first("ret_1")).cache())
    pairs = [(a, b) for i, a in enumerate(coins) for b in coins[i + 1:]]
    if not pairs:
        return None
    row = wide.agg(*[F.corr(a, b).alias(f"{a}_{b}") for a, b in pairs]).first()
    m = {a: {a: 1.0} for a in coins}
    for a, b in pairs:
        v = row[f"{a}_{b}"]
        m[a][b] = m[b][a] = None if v is None or v != v else float(v)
    return {"source": source, "coins": coins, "matrix": m}


def large_trades(trades):
    d = trades.withColumn("usd", F.col("price") * F.col("quantity"))
    cut = d.groupBy("source").agg(F.percentile_approx("usd", 0.99, 10000).alias("cut"),
                                  F.percentile_approx("usd", 0.5, 10000).alias("median"))
    return [r.asDict() for r in d.join(cut, "source").groupBy("source", "cut", "median").agg(
        F.max("usd").alias("largest"),
        (F.sum(F.when(F.col("usd") >= F.col("cut"), F.col("usd"))) / F.sum("usd")).alias("share"),
        F.avg(F.when(F.col("usd") >= F.col("cut"), (F.col("side") == "Buy").cast("double"))).alias("buys"),
    ).orderBy("source").collect()]


def by_hour(bars):
    """Per active minute, so hours with more collection time do not look busier."""
    per_min = bars.groupBy("source", "minute").agg(F.sum("trades").alias("trades"),
                                                   F.sum("usd_volume").alias("usd"), F.avg("range_bps").alias("rng"))
    return [r.asDict() for r in per_min.withColumn("hour", F.hour(F.timestamp_seconds("minute")))
            .groupBy("hour").pivot("source", ["bybit", "kraken"])
            .agg(F.count(F.lit(1)).alias("mins"), F.avg("trades").alias("trades"), F.avg("usd").alias("usd"),
                 F.avg("rng").alias("rng")).orderBy("hour").collect()]


def report(summary, results, extra):
    L = ["# Batch layer and ML results", "",
         "Generated by `spark/batch_ml.py`. All figures come from this run.", "", "## Data", "",
         f"- Raw rows read: {summary['raw_rows']:,}",
         f"- Trades after cleaning and removing duplicates: {summary['clean_rows']:,}",
         f"- Period (UTC): {summary['first_trade']} to {summary['last_trade']}",
         f"- Test period starts (UTC): {summary['test_start']} (last 20% of the period)", "",
         "| Exchange | Trades | One-minute rows | Average trades per active minute |", "|---|---|---|---|"]
    for s in summary["sources"]:
        L.append(f"| {s['source']} | {s['trades']:,} | {s['bars']:,} | {s['per_min']:.1f} |")
    q = extra["quality"]
    L += ["", "## Data quality", "",
          "| Exchange | Rows read | Missing values | Invalid values | Duplicates removed | Kept | Minutes with trades | Longest break |",
          "|---|---|---|---|---|---|---|---|"]
    for s in q["sources"]:
        L.append(f"| {s['source']} | {s['rows']:,} | {s['missing']:,} | {s['invalid']:,} | {s['duplicates']:,} | {s['kept']:,} | "
                 f"{s['active_minutes']:,} of {s['span_minutes']:,} ({s['active_minutes'] / s['span_minutes']:.0%}) | {s['longest_gap']:,} min |")
    L += ["", f"Unreadable rows: {q['unreadable']:,}. Duplicates are expected, because HDFS holds both the live copy "
          "and a full re-read of Kafka. Breaks are times when collection was off."]
    L += ["", "## Price gap between exchanges", "",
          "Gap = (Kraken average price - Bybit average price) / Bybit average price, in basis points "
          "(1 bp = 0.01%), for minutes where both exchanges traded.", "",
          "| Coin | Minutes | Average gap | Average size of gap | Largest size |", "|---|---|---|---|---|"]
    for s in summary["spread"]:
        L.append(f"| {s['base']} | {s['n']:,} | {s['mean']:.2f} | {s['mean_abs']:.2f} | {s['max_abs']:.2f} |")
    L += ["", "## Who moves first?", "",
          "Correlation of 5-second price changes when one exchange is shifted in time. "
          "'Bybit first' averages the correlations where Kraken follows 5-30 seconds later; 'Kraken first' is the reverse.", ""]
    if extra["lead"]:
        L += ["| Coin | Same moment | Bybit first | Kraken first | Strongest at |", "|---|---|---|---|---|"]
        for r in extra["lead"]:
            at = ("same moment" if r["lag"] == 0 else
                  f"{'Bybit' if r['lag'] > 0 else 'Kraken'} {abs(r['lag'])}s earlier")
            same = "-" if r["same_time"] is None else f"{r['same_time']:.3f}"
            L.append(f"| {r['base']} | {same} | {r['bybit_first']:.3f} | {r['kraken_first']:.3f} | {at} ({r['corr']:.3f}) |")
        L += ["", "Kraken has fewer trades, so its last price is often older. That alone can make Kraken look slower."]
    else:
        L.append("Not enough data.")
    c = extra["correlation"]
    if c:
        L += ["", "## Which coins move together?", "",
              f"Correlation of one-minute price changes on {c['source'].capitalize()}: 1 means always together, 0 means unrelated.", "",
              "| Coin | " + " | ".join(c["coins"]) + " |", "|---|" + "---|" * len(c["coins"])]
        for x in c["coins"]:
            L.append(f"| **{x}** | " + " | ".join("-" if c["matrix"][x].get(y) is None else f"{c['matrix'][x][y]:.2f}"
                                                  for y in c["coins"]) + " |")
    L += ["", "## Large trades (top 1% by USD value)", "",
          "| Exchange | Typical trade | Top 1% starts at | Largest | Share of all USD volume | Share that are buys |",
          "|---|---|---|---|---|---|"]
    for r in extra["large"]:
        L.append(f"| {r['source']} | ${r['median']:,.0f} | ${r['cut']:,.0f} | ${r['largest']:,.0f} | "
                 f"{r['share']:.0%} | {r['buys']:.0%} |")
    L += ["", "## Activity by hour (UTC, Cairo winter time is UTC+2)", "",
          "Averages per active minute, all coins together.", "",
          "| Hour | Bybit trades | Kraken trades | Bybit USD | Kraken USD | Minutes collected |", "|---|---|---|---|---|---|"]

    def num(v, p=""):
        return "-" if v is None else f"{p}{v:,.0f}"
    for r in extra["hours"]:
        L.append(f"| {r['hour']:02d}:00 | {num(r['bybit_trades'])} | {num(r['kraken_trades'])} | {num(r['bybit_usd'], '$')} | "
                 f"{num(r['kraken_usd'], '$')} | {max(r['bybit_mins'] or 0, r['kraken_mins'] or 0)} |")

    ok = [r for r in results if r["status"] == "ok"]
    L += ["", "## Prediction tasks: summary", ""]
    if ok:
        order = {"yes": 0, "unclear": 1, "no": 2}
        L += ["| Task | Exchange | Chosen algorithm | Result on test | Baseline | Beats baseline? |", "|---|---|---|---|---|---|"]
        for r in sorted(ok, key=lambda r: (order[r["beats_baseline"]], -r["gain"])):
            c = next(x for x in r["algorithms"] if x["algorithm"] == r["chosen"])
            k, label = ("accuracy", "accuracy") if r["type"] == "classification" else ("rmse", "RMSE")
            L.append(f"| {r['task']} | {r['source']} | {r['chosen']} | {label} {c[k]:.3f} | "
                     f"{r['baseline']:.3f} ({r['baseline_name']}) | **{r['beats_baseline']}** |")
        L += ["", "'Unclear' means better than the baseline, but by less than the margin of error "
              "(classification: two standard errors; volume: 5% lower RMSE)."]
    for r in results:
        if r["status"] != "ok":
            L.append(f"- {r['task']} / {r['source']}: skipped, {r['status']} "
                     f"({r['train_rows']} train / {r['test_rows']} test rows)")
    if ok:
        L += ["", "## Algorithm comparison", "",
              "The algorithm was chosen on the validation period (AUC, or RMSE for volume), not on the test scores.", ""]
        for kind, heads in (("classification", ("accuracy", "f1", "auc")), ("regression", ("rmse", "r2"))):
            rows = [r for r in ok if r["type"] == kind]
            if not rows:
                continue
            L += ["| Task | Exchange | Algorithm | Validation | " + " | ".join("Test " + h for h in heads) + " |",
                  "|---|---|---|---|" + "---|" * len(heads)]
            for r in rows:
                for x in r["algorithms"]:
                    name = f"**{x['algorithm']}** (chosen)" if x["algorithm"] == r["chosen"] else x["algorithm"]
                    L.append(f"| {r['task']} | {r['source']} | {name} | {x['validation']:.3f} | "
                             + " | ".join(f"{x[h]:.3f}" for h in heads) + " |")
            L.append("")
        L += ["## Most useful features (chosen models)", ""]
        for r in ok:
            L.append(f"- **{r['task']} / {r['source']}:** " + ", ".join(f"{n} ({v:.2f})" for n, v in r["top_features"]))

    g = extra["groups"]
    L += ["", "## Groups of similar minutes (K-Means)", ""]
    if g:
        L += [f"{g['k']} groups gave the best separation (silhouette {g['silhouette']}; 1 is perfect, near 0 means overlapping). "
              "Values show distance from that coin's normal level on that exchange: 0 is normal, +1 is clearly high, -1 clearly low.", "",
              "| Group | Share of minutes | " + " | ".join(g["labels"]) + " | Share from Kraken |",
              "|---|---|" + "---|" * (len(g["labels"]) + 1)]
        for i, x in enumerate(g["groups"], 1):
            L.append(f"| {i} | {x['share']:.0%} | " + " | ".join(f"{z:+.1f}" for z in x["z"]) + f" | {x['kraken']:.0%} |")
    else:
        L.append("Not enough data.")
    L += ["", "## How to read this", "",
          "- A model that does not beat its baseline has not learned anything useful.",
          "- Baseline is the better of two naive guesses: the most common class, or a simple rule. "
          "Spread rule: the gap narrows if it is above its 5-minute average, otherwise it widens. "
          "Volatility rule: the next minute is like this one. Direction has no rule.",
          "- The price gap model is a second version. The first lost to the simple rule, so it now also sees the gap's "
          "distance from its 5-minute average, which is what the rule uses. Results of the first run are in "
          "`spark/output_first_run`.",
          "- Coins move together, so the real margin of error is somewhat larger than the one used here.",
          "- Kraken prices are in USD and Bybit prices in USDT, so part of the gap is the USD/USDT rate, "
          "not a difference between the exchanges.",
          "- The gap ignores fees and transfer time, so it is not a profit estimate.",
          "- The data covers only the period shown above, so results may differ in other market conditions.", ""]
    return "\n".join(L)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", nargs="+", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--hdfs-out")
    ap.add_argument("--glob", default="*.txt", help="skips Flume's unfinished .tmp files")
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("Crypto batch features and ML")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.read.schema(SCHEMA).option("recursiveFileLookup", "true")
           .option("pathGlobFilter", a.glob).json(a.input))
    raw_rows = raw.count()
    trades = clean(raw).cache()
    clean_rows = trades.count()
    print(f"[BATCH] raw={raw_rows:,} clean={clean_rows:,}")
    if clean_rows == 0:
        raise SystemExit("[BATCH] No trades found at the input path. Check that Flume wrote .txt files.")

    bars = minute_bars(trades).cache()
    lo, hi = bars.agg(F.min("minute"), F.max("minute")).first()
    # Cutoff by minutes that have data, so hours with the laptop off do not distort the split
    minutes = bars.select("minute").distinct()
    val_start, cutoff = (int(x) for x in minutes.approxQuantile("minute", [0.7, 0.8], 0.0))
    cuts = (val_start, cutoff)

    # ---- per-exchange features ----
    feats = add_history(bars, ["source", "base"],
                        ["close", "range_bps", "log_volume", "buy_ratio", "trades"])
    feats = (feats
             .withColumn("ret_1", (F.col("close") / F.col("close_prev") - 1) * 10000)
             .withColumn("ret_vs_mean5", (F.col("close") / F.col("close_mean5") - 1) * 10000)
             .withColumn("close_vs_vwap", (F.col("close") / F.col("vwap") - 1) * 10000)).cache()
    cols = ["ret_1", "ret_vs_mean5", "close_vs_vwap", "range_bps", "range_bps_prev", "range_bps_mean5",
            "log_volume", "log_volume_prev", "log_volume_mean5", "buy_ratio", "buy_ratio_mean5",
            "trades", "trades_mean5"]

    # ---- cross-exchange gap ----
    side = ["vwap", "range_bps", "log_volume", "buy_ratio", "trades"]
    k = bars.filter("source = 'kraken'").select("base", "minute", *[F.col(c).alias("k_" + c) for c in side])
    b = bars.filter("source = 'bybit'").select("base", "minute", *[F.col(c).alias("b_" + c) for c in side])
    gap = (k.join(b, ["base", "minute"])
           .withColumn("gap_bps", (F.col("k_vwap") / F.col("b_vwap") - 1) * 10000)
           .withColumn("abs_gap", F.abs("gap_bps")))
    # gap_vs_mean5 is what the simple rule looks at, so the model gets it too
    gap = (add_history(gap, ["base"], ["gap_bps", "abs_gap"])
           .withColumn("gap_vs_mean5", F.col("abs_gap") - F.col("abs_gap_mean5"))).cache()
    gap_cols = ["gap_bps", "gap_bps_prev", "gap_bps_mean5", "abs_gap", "abs_gap_prev", "abs_gap_mean5", "gap_vs_mean5",
                "k_range_bps", "b_range_bps", "k_log_volume", "b_log_volume",
                "k_buy_ratio", "b_buy_ratio", "k_trades", "b_trades"]

    results, models, predictions = [], {}, {}

    def keep(out):
        res, fitted = out
        results.append(res)
        if fitted is not None:
            model, kept = fitted
            if kept:
                predictions[res["source"]] = kept
            models[f"{res['task']}_{res['source'].replace('+', '_')}"] = model
        print("[ML]", json.dumps(res))

    gap_l = (gap.filter("abs_gap_next IS NOT NULL")
             .withColumn("label", (F.col("abs_gap_next") > F.col("abs_gap")).cast("double"))
             .withColumn("rule", (F.col("abs_gap") <= F.col("abs_gap_mean5")).cast("double")))
    keep(run_task(gap_l, "spread", "kraken+bybit", gap_cols, cuts, "classification", "rule"))

    for s in ("bybit", "kraken"):
        d = feats.filter(F.col("source") == s)
        # unchanged prices are neither up nor down, so they are left out
        keep(run_task(d.filter("close_next IS NOT NULL AND close_next <> close")
                      .withColumn("label", (F.col("close_next") > F.col("close")).cast("double")),
                      "direction", s, cols, cuts, "classification"))
        # "usual level" = each coin's median, measured before the validation period
        med = (d.filter(F.col("minute") + 60 < val_start).groupBy("base")
               .agg(F.percentile_approx("range_bps", 0.5).alias("med")))
        keep(run_task(d.join(med, "base").filter("range_bps_next IS NOT NULL")
                      .withColumn("label", (F.col("range_bps_next") > F.col("med")).cast("double"))
                      .withColumn("rule", (F.col("range_bps") > F.col("med")).cast("double")),
                      "volatility", s, cols, cuts, "classification", "rule"))
        keep(run_task(d.withColumn("label", F.col("log_volume_next")),
                      "volume", s, cols, cuts, "regression", "log_volume"))

    print("[BATCH] Market analysis...")
    extra = {"groups": minute_groups(feats), "lead": who_moves_first(trades),
             "large": large_trades(trades), "hours": by_hour(bars),
             "quality": data_quality(raw, trades, bars), "correlation": coin_correlation(feats)}

    # ---- save ----
    def utc(sec):
        return spark.sql(f"SELECT date_format(timestamp_seconds({sec}), 'yyyy-MM-dd HH:mm')").first()[0]

    counts = {r["source"]: r["count"] for r in trades.groupBy("source").count().collect()}
    nbars = {r["source"]: (r["bars"], r["mins"]) for r in bars.groupBy("source").agg(
        F.count("*").alias("bars"), F.countDistinct("minute").alias("mins")).collect()}
    summary = {
        "raw_rows": raw_rows, "clean_rows": clean_rows, "first_trade": utc(lo), "last_trade": utc(hi),
        "test_start": utc(cutoff),
        "sources": [{"source": s, "trades": counts[s], "bars": nbars[s][0], "per_min": counts[s] / nbars[s][1]}
                    for s in sorted(counts)],
        "spread": [r.asDict() for r in gap.groupBy("base").agg(
            F.count("*").alias("n"), F.avg("gap_bps").alias("mean"), F.avg("abs_gap").alias("mean_abs"),
            F.max("abs_gap").alias("max_abs")).orderBy("base").collect()]}

    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, "ml_results.json"), "w", encoding="utf-8") as f:
        json.dump({"summary": summary, "results": results, "analysis": extra}, f, indent=2)
    with open(os.path.join(a.out, "predictions.json"), "w", encoding="utf-8") as f:
        json.dump(predictions, f)
    with open(os.path.join(a.out, "ML_RESULTS.md"), "w", encoding="utf-8") as f:
        f.write(report(summary, results, extra))
    print(f"[BATCH] Report written to {a.out}")

    if a.hdfs_out:
        bars.coalesce(1).write.mode("overwrite").parquet(a.hdfs_out + "/features/minute_bars")
        gap.coalesce(1).write.mode("overwrite").parquet(a.hdfs_out + "/features/spread")
        for name, m in models.items():
            m.write().overwrite().save(f"{a.hdfs_out}/models/{name}")
        print(f"[BATCH] Features and {len(models)} models saved to {a.hdfs_out}")
    spark.stop()


if __name__ == "__main__":
    main()
