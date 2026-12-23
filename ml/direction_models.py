#!/usr/bin/env python3
"""
Will the price be higher one minute from now? Advanced and ensemble models, per exchange.

Method
  - The newest part of the data is the FINAL TEST. It is used once, after every choice is made.
  - All choices use walk-forward checks on the older data: train on the past, score the next block.
  - Training uses a sample every 15 seconds; scoring uses whole minutes only, like the Spark job.
  - Ensembles: plain average of all models, and stacking (a small model that weighs the others).

Usage: python direction_models.py --bars ../spark/direction/bars_5s.csv.gz --out results
"""
import argparse
import json
import os
import warnings

import joblib
import numpy as np
import pandas as pd
from catboost import CatBoostClassifier
from lightgbm import LGBMClassifier
from sklearn.ensemble import ExtraTreesClassifier, HistGradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.neural_network import MLPClassifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import QuantileTransformer
from xgboost import XGBClassifier

import direction_features as D

warnings.filterwarnings("ignore")
SEED, JOBS = 42, os.cpu_count()
FOLDS = 5


def scaled(model):
    return make_pipeline(SimpleImputer(strategy="median"),
                         QuantileTransformer(output_distribution="normal", n_quantiles=200, random_state=SEED), model)


MODELS = {
    "Logistic Regression": lambda: scaled(LogisticRegression(C=0.02, max_iter=500)),
    "Extra Trees": lambda: make_pipeline(SimpleImputer(strategy="median"), ExtraTreesClassifier(
        n_estimators=400, max_depth=10, min_samples_leaf=40, max_features=0.3, n_jobs=JOBS, random_state=SEED)),
    "LightGBM": lambda: LGBMClassifier(
        n_estimators=300, learning_rate=0.02, num_leaves=15, min_child_samples=150, subsample=0.7, subsample_freq=1,
        colsample_bytree=0.4, reg_lambda=20, n_jobs=JOBS, random_state=SEED, verbose=-1),
    "XGBoost": lambda: XGBClassifier(
        n_estimators=300, learning_rate=0.02, max_depth=4, min_child_weight=60, subsample=0.7, colsample_bytree=0.4,
        reg_lambda=20, n_jobs=JOBS, random_state=SEED, eval_metric="logloss"),
    "CatBoost": lambda: CatBoostClassifier(
        iterations=400, learning_rate=0.03, depth=5, l2_leaf_reg=20, rsm=0.4, random_seed=SEED, verbose=0,
        allow_writing_files=False, thread_count=JOBS),
    "Neural Network": lambda: scaled(MLPClassifier(
        hidden_layer_sizes=(48, 16), alpha=3.0, learning_rate_init=5e-4, batch_size=512, early_stopping=True,
        max_iter=60, random_state=SEED)),
}


def matrix(d, cols):
    x = d[cols].replace([np.inf, -np.inf], np.nan).astype("float32")
    for c in D.COINS:
        x["is_" + c] = (d["base"] == c).astype("float32")
    return x


def fit_predict(train, test, cols, keep=None):
    """keep: optional dict that receives the fitted models."""
    xa, xb = matrix(train, cols), matrix(test, cols)
    out = {}
    for n, make in MODELS.items():
        model = make().fit(xa, train.y)
        out[n] = model.predict_proba(xb)[:, 1]
        if keep is not None:
            keep[n] = model
    return pd.DataFrame(out, index=test.index)


def logit(p):
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return np.log(p / (1 - p))


def score(y, p):
    acc = float(((p > 0.5) == y).mean())
    up = float(y.mean())
    return {"n": int(len(y)), "accuracy": acc, "auc": float(roc_auc_score(y, p)), "baseline": max(up, 1 - up)}


def interval(d, p, reps=1000):
    """95% range for accuracy. Resamples whole 30-minute blocks, because coins and minutes are related."""
    ok = ((p > 0.5) == d.y.values).astype(float)
    g = pd.DataFrame({"b": d.time.values // 1800, "ok": ok}).groupby("b")["ok"].agg(["sum", "count"]).values
    rng = np.random.default_rng(SEED)
    i = rng.integers(0, len(g), (reps, len(g)))
    s = g[i].sum(axis=1)
    return [float(v) for v in np.quantile(s[:, 0] / s[:, 1], [0.025, 0.975])]


def simple_rule(d):
    """No machine learning: the price returns to its normal gap with the other exchange."""
    return float(((d.gap_dev_300 < 0) == (d.y == 1)).mean())


def confident(d, p, level):
    m = np.abs(p - 0.5) >= level
    return None if m.sum() < 30 else {"share": float(m.mean()), "n": int(m.sum()),
                                      "accuracy": float(((p[m] > 0.5) == d.y.values[m]).mean())}


def walk_forward(d, cols, horizon):
    """Out-of-sample predictions for the last 60% of the development data."""
    times = np.sort(d.time.unique())
    edges = [times[int(len(times) * q)] for q in np.linspace(0.4, 1, FOLDS + 1)[:-1]] + [times[-1] + 1]
    parts = []
    for a, b in zip(edges[:-1], edges[1:]):
        train = d[(d.time < a - horizon) & (d.time % 15 == 0)]
        test = d[(d.time >= a) & (d.time < b) & (d.time % 60 == 0)]
        if len(test) and train.y.nunique() == 2:
            parts.append(fit_predict(train, test, cols).assign(fold=len(parts)))
    return pd.concat(parts)


def stack(oof, y):
    return LogisticRegression(C=0.05, max_iter=500).fit(logit(oof[list(MODELS)].values), y)


def study(df, src, horizon, test_start, log=print):
    d = D.build(df, src, horizon)
    cols = D.feature_names(d)
    dev, final = d[d.time < test_start - horizon], d[(d.time >= test_start) & (d.time % 60 == 0)]
    log(f"\n=== {src}, {horizon}s ahead: {len(dev[dev.time % 60 == 0]):,} development minutes, {len(final):,} final test")

    oof = walk_forward(dev, cols, horizon)
    y = dev.y.loc[oof.index]
    cv = {n: score(y, oof[n]) for n in MODELS}
    cv["Average ensemble"] = score(y, oof[list(MODELS)].mean(axis=1))
    # the stacker is checked on later blocks than the ones it learned from
    p = pd.Series(np.nan, index=oof.index)
    for k in range(1, int(oof.fold.max()) + 1):
        tr, te = oof.fold < k, oof.fold == k
        p[te] = stack(oof[tr], y[tr]).predict_proba(logit(oof.loc[te, list(MODELS)].values))[:, 1]
    cv["Stacking ensemble"] = score(y[p.notna()], p.dropna())
    # fair choice: everything compared on the same later blocks
    later = oof.fold >= 1
    cand = {n: score(y[later], oof.loc[later, n])["auc"] for n in MODELS}
    cand["Average ensemble"] = score(y[later], oof.loc[later, list(MODELS)].mean(axis=1))["auc"]
    cand["Stacking ensemble"] = cv["Stacking ensemble"]["auc"]
    chosen = max(cand, key=cand.get)
    for n, r in cv.items():
        log(f"  {n:20s} accuracy {r['accuracy']:.4f}  auc {r['auc']:.4f}  (most common class {r['baseline']:.4f}){'  <- chosen' if n == chosen else ''}")
    return {"source": src, "horizon": horizon, "cv": cv, "selection_auc": cand, "chosen": chosen,
            "dev": dev, "final": final, "oof": oof, "y": y, "cols": cols}


def final_test(s, log=print):
    dev, final = s["dev"], s["final"]
    fitted = {}
    preds = fit_predict(dev[dev.time % 15 == 0], final, s["cols"], fitted)
    preds["Average ensemble"] = preds[list(MODELS)].mean(axis=1)
    fitted["Stacking ensemble"] = stack(s["oof"], s["y"])
    preds["Stacking ensemble"] = fitted["Stacking ensemble"].predict_proba(logit(preds[list(MODELS)].values))[:, 1]
    res = {n: score(final.y, preds[n]) for n in preds}
    p = preds[s["chosen"]].values
    best = {**res[s["chosen"]], "range95": interval(final, p), "rule_accuracy": simple_rule(final),
            "move_bps": float(final.fut_ret.abs().mean()), "gain_bps": float((np.sign(p - 0.5) * final.fut_ret).mean()),
            "confident": {str(v): confident(final, p, v) for v in (0.05, 0.1, 0.15)},
            "by_coin": {c: score(g.y, preds.loc[g.index, s["chosen"]]) for c, g in final.groupby("base") if g.y.nunique() == 2}}
    log(f"\n>>> FINAL TEST {s['source']} {s['horizon']}s, {s['chosen']}: accuracy {best['accuracy']:.4f} "
        f"(95% {best['range95'][0]:.3f}-{best['range95'][1]:.3f}), auc {best['auc']:.4f}, most common class {best['baseline']:.4f}, simple rule {best['rule_accuracy']:.4f}")
    return {"all": res, "best": best, "preds": preds, "fitted": fitted}


def markdown(rep):
    when = lambda t: pd.to_datetime(t, unit="s").strftime("%d %b %H:%M")
    ex = rep["exchanges"]
    gains = ", ".join(f"{r['best']['gain_bps']:.1f} bps on {s.capitalize()}" for s, r in ex.items())
    L = ["# Price direction: advanced and ensemble models", "",
         f"Question: will the price be higher {rep['horizon']} seconds from now? Generated by `ml/direction_models.py`.", "",
         f"The final test covers {when(rep['test_start'])} to {when(rep['data_end'])} UTC. It was used once, after all choices were made.", "",
         "## Final test", "",
         "| Exchange | Chosen model | Accuracy | 95% range | AUC | Most common answer | Simple rule | Predictions |", "|---|---|---|---|---|---|---|---|"]
    for s, r in ex.items():
        b = r["best"]
        L.append(f"| {s.capitalize()} | {r['chosen']} | **{b['accuracy']:.1%}** | {b['range95'][0]:.1%} to {b['range95'][1]:.1%} | {b['auc']:.3f} | "
                 f"{b['baseline']:.1%} | {b['rule_accuracy']:.1%} | {b['n']:,} |")
    L += ["", "Simple rule: the price returns to its normal gap with the other exchange (average of the last 5 minutes).", "",
          "## When the model is more certain", "", "| Exchange | Model's own probability | Share of predictions | Accuracy |", "|---|---|---|---|"]
    for s, r in ex.items():
        for k, c in r["best"]["confident"].items():
            if c:
                L.append(f"| {s.capitalize()} | at least {0.5 + float(k):.0%} | {c['share']:.0%} ({c['n']}) | {c['accuracy']:.1%} |")
    L += ["", "## All models", "", "Walk-forward: average over five later blocks of the older data. The model was chosen there by AUC.", "",
          "| Exchange | Model | Walk-forward accuracy | Walk-forward AUC | Final accuracy | Final AUC |", "|---|---|---|---|---|---|"]
    for s, r in ex.items():
        for n, v in r["walk_forward"].items():
            f = r["final"][n]
            nm = f"**{n}** (chosen)" if n == r["chosen"] else n
            L.append(f"| {s.capitalize()} | {nm} | {v['accuracy']:.1%} | {v['auc']:.3f} | {f['accuracy']:.1%} | {f['auc']:.3f} |")
    L += ["", "## Limits", "",
          "- Part of the signal comes from old prices: when an exchange has not traded for some seconds, its last price lags the other one and then catches up. "
          "That is predictable, but hard to trade on.",
          f"- The average move in the predicted direction was {gains}. "
          "Trading fees are usually larger than that, so this is not a trading strategy.",
          "- Minutes where the price did not change are left out, because they are neither up nor down.",
          "- The final test is only a few hours long. More data would narrow the 95% range.", ""]
    return "\n".join(L)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bars", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--horizon", type=int, default=60)
    ap.add_argument("--test-start", type=int, help="Unix time; default keeps the newest 20%% of recorded minutes")
    ap.add_argument("--dev-only", action="store_true", help="do not touch the final test")
    a = ap.parse_args()
    bars = D.load(a.bars)
    mins = np.sort((bars.t // 60).unique())
    start = a.test_start or int(mins[int(len(mins) * 0.8)] * 60)
    os.makedirs(a.out, exist_ok=True)
    report = {"test_start": start, "data_end": int(bars.t.max()), "horizon": a.horizon, "exchanges": {}}
    for source in ("bybit", "kraken"):
        s = study(bars, source, a.horizon, start)
        r = {"chosen": s["chosen"], "walk_forward": s["cv"], "selection_auc": s["selection_auc"]}
        if not a.dev_only:
            f = final_test(s)
            r.update(final=f["all"], best=f["best"])
            # load with joblib.load; needs the library versions in requirements.txt
            need = {"Average ensemble": list(MODELS), "Stacking ensemble": list(MODELS) + ["Stacking ensemble"]}
            names = need.get(s["chosen"], [s["chosen"]])
            joblib.dump({"chosen": s["chosen"], "features": s["cols"], "horizon": a.horizon,
                         "models": {n: f["fitted"][n] for n in names}},
                        os.path.join(a.out, f"model_{source}.joblib"), compress=3)
            s["final"][["time", "base", "close", "fut_ret", "y"]].assign(
                probability_up=f["preds"][s["chosen"]].round(4)).to_csv(
                os.path.join(a.out, f"predictions_{source}.csv"), index=False)
        report["exchanges"][source] = r
    with open(os.path.join(a.out, "direction_results.json"), "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    if not a.dev_only:
        with open(os.path.join(a.out, "DIRECTION_RESULTS.md"), "w", encoding="utf-8") as fh:
            fh.write(markdown(report))
