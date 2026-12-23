"""Features and labels for price direction, built from 5-second bars of both exchanges.

Every feature at time t uses only trades before t. The label compares the last price at t
with the last price `horizon` seconds later. Unchanged prices are left out (neither up nor down).
"""
import numpy as np
import pandas as pd

STEP = 5
COINS = ["BTC", "ETH", "SOL", "XRP", "ADA", "DOGE"]
STALE = 60 // STEP            # a price older than 60 seconds counts as missing
WINDOWS = [5, 15, 30, 60, 120, 300, 900]


def load(path):
    df = pd.read_csv(path)
    df["base"] = df["base"].astype(str)
    return df


def panels(df):
    """Wide tables on a regular 5-second grid. Row t holds what is known at the END of bar t."""
    grid = np.arange(df.t.min(), df.t.max() + STEP, STEP)
    out = {}
    for (src, coin), g in df.groupby(["source", "base"]):
        g = g.set_index("t").reindex(grid)
        traded = g["close"].notna()
        p = pd.DataFrame(index=grid)
        p["close"] = g["close"].ffill(limit=STALE)
        pos = pd.Series(np.where(traded, np.arange(len(grid)), np.nan), index=grid).ffill()
        p["age"] = (np.arange(len(grid)) - pos) * STEP
        for c in ("trades", "buys", "usd", "buy_usd", "qty"):
            p[c] = g[c].fillna(0.0)
        p["high"], p["low"], p["max_usd"] = g["high"], g["low"], g["max_usd"]
        out[src, coin] = p
    return grid, out


def collecting(grid, P, src):
    """True where the exchange was being recorded: some coin traded in the last minute."""
    n = sum(P[src, c]["trades"] for c in COINS if (src, c) in P)
    return n.rolling(STALE, min_periods=1).sum() > 0


def build(df, src, horizon=60, target="price"):
    """target: "price" = is the price higher later; "money" = is more USD traded than in the last minute."""
    other = "kraken" if src == "bybit" else "bybit"
    grid, P = panels(df)
    live = collecting(grid, P, src) & collecting(grid, P, other)
    # the last 15 minutes must be recorded, so windows never span a break
    steady = live.astype(float).rolling(900 // STEP).min() == 1
    h = horizon // STEP

    logs = {k: np.log(v["close"]) for k, v in P.items()}
    rets = {(k, w): logs[k] - logs[k].shift(w // STEP) for k in P for w in WINDOWS}
    market = {(s, w): pd.concat([rets[(s, c), w] for c in COINS if (s, c) in P], axis=1).mean(axis=1) * 1e4
              for s in (src, other) for w in (5, 15, 60, 300)}
    rows = []
    for coin in COINS:
        if (src, coin) not in P or (other, coin) not in P:
            continue
        me, ot = P[src, coin], P[other, coin]
        f = pd.DataFrame(index=grid)
        f["base"] = coin
        f["close"] = me["close"]
        for w in WINDOWS:
            f[f"ret_{w}"] = rets[(src, coin), w] * 1e4
            f[f"other_ret_{w}"] = rets[(other, coin), w] * 1e4
        # where is my last price compared with the other exchange, after removing the normal gap?
        gap = (logs[src, coin] - logs[other, coin]) * 1e4
        for w in (60, 300, 900):
            f[f"gap_dev_{w}"] = gap - gap.rolling(w // STEP, min_periods=w // STEP // 3).mean()
        f["gap"] = gap
        f["age"], f["other_age"] = me["age"], ot["age"]
        for name, x in (("", me), ("other_", ot)):
            for w in (5, 15, 60, 300):
                k = w // STEP
                usd, buy = x["usd"].rolling(k).sum(), x["buy_usd"].rolling(k).sum()
                n, nb = x["trades"].rolling(k).sum(), x["buys"].rolling(k).sum()
                f[f"{name}flow_{w}"] = ((2 * buy - usd) / usd.where(usd > 0)).fillna(0.0)
                f[f"{name}nflow_{w}"] = ((2 * nb - n) / n.where(n > 0)).fillna(0.0)
                if w >= 60:
                    f[f"{name}lusd_{w}"] = np.log1p(usd)
                    f[f"{name}ln_{w}"] = np.log1p(n)
            f[f"{name}burst"] = np.log1p(x["usd"].rolling(12).sum()) - np.log1p(x["usd"].rolling(180).mean() * 12)
            f[f"{name}big"] = np.log1p(x["max_usd"].rolling(12, min_periods=1).max().fillna(0.0))
            hi = x["high"].rolling(60, min_periods=1).max()
            lo = x["low"].rolling(60, min_periods=1).min()
            f[f"{name}range_300"] = (hi / lo - 1) * 1e4
            f[f"{name}pos_300"] = ((x["close"] - lo) / (hi - lo).where(hi > lo)).fillna(0.5)
            vwap = x["usd"].rolling(60).sum() / x["qty"].rolling(60).sum().replace(0, np.nan)
            f[f"{name}vs_vwap_300"] = (x["close"] / vwap - 1) * 1e4
        for lead in ("BTC", "ETH"):
            for s, nm in ((src, "me"), (other, "ot")):
                for w in (5, 15, 60):
                    f[f"{lead}_{nm}_{w}"] = rets[(s, lead), w] * 1e4
        for (s, w), v in market.items():
            f[f"mkt_{'me' if s == src else 'ot'}_{w}"] = v
        fut = me["close"].shift(-h)
        f["fut_ret"] = (np.log(fut) - np.log(me["close"])) * 1e4
        ok = steady & (live.astype(float)[::-1].rolling(h).min()[::-1].shift(-1) == 1)
        traded = me["trades"].rolling(12).sum() > 0
        if target == "money":
            # a quiet next minute is a real answer (less money), so it stays in
            now, later = me["usd"].rolling(h).sum(), me["usd"].rolling(h).sum().shift(-h)
            f["usd_now"], f["usd_next"] = now, later
            f = f[ok & traded & later.notna()].drop(columns="fut_ret")
            f.insert(0, "time", f.index + STEP)
            rows.append(f.reset_index(drop=True))
            continue
        # same rule as the Spark job: a trade in this minute and in the next one
        ok &= traded & (me["trades"].rolling(h).sum().shift(-h) > 0) & f["fut_ret"].notna()
        f = f[ok]
        # bar t covers [t, t+5): everything is known at t+5
        f.insert(0, "time", f.index + STEP)
        rows.append(f.reset_index(drop=True))
    out = pd.concat(rows, ignore_index=True).sort_values(["time", "base"], ignore_index=True)
    if target == "money":
        out["y"] = (out["usd_next"] > out["usd_now"]).astype(int)
        return out
    out["y"] = (out["fut_ret"] > 0).astype(int)
    return out[out["fut_ret"] != 0].reset_index(drop=True)


def feature_names(d):
    return [c for c in d.columns if c not in ("time", "base", "close", "fut_ret", "usd_now", "usd_next", "y")]
