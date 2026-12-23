"""Fast tests for the Python parts. No Docker or internet needed.

    pip install -r tests/requirements.txt
    pytest tests
"""
import importlib
import sys
import types
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
for folder in ("producers", "flink", "ml"):
    sys.path.insert(0, str(ROOT / folder))

# The producers only need these packages when they run, not for the functions tested here
kafka = types.ModuleType("kafka")
kafka.KafkaProducer = kafka.KafkaConsumer = object
sys.modules.setdefault("kafka", kafka)
sys.modules.setdefault("websockets", types.ModuleType("websockets"))

kraken = importlib.import_module("producer_kraken_kafka")
bybit = importlib.import_module("producer_bybit_kafka")
writer = importlib.import_module("flink_influx_writer")
features = importlib.import_module("direction_features")


def test_both_exchanges_get_the_same_format():
    k = kraken.normalize({"symbol": "BTC/USD", "price": 100.5, "qty": 2, "side": "buy",
                          "trade_id": 7, "timestamp": "2026-12-15T12:00:00.250000Z"})
    b = bybit.normalize({"s": "BTCUSDT", "p": "100.4", "v": "3", "S": "Buy", "T": 1797336000250, "i": "x1"})
    assert k.keys() == b.keys()
    assert k["base"] == b["base"] == "BTC"
    assert k["side"] == b["side"] == "Buy"
    assert k["timestamp"] == b["timestamp"] == 1797336000250
    assert (k["quote"], b["quote"]) == ("USD", "USDT")


def test_flink_row_becomes_an_influx_point():
    row = {"window_end": "2026-12-15 18:08:00", "base": "ETH", "spread_bps": -8.5}
    assert writer.to_point("flink-spread-1m", row).to_line_protocol() == \
        "flink_spread,base=ETH spread_bps=-8.5 1797358080000000"


@pytest.mark.parametrize("amount, words", [(-21.0, "0.21% cheaper"), (35.0, "0.35% more expensive")])
def test_gap_alert_says_which_exchange_is_cheaper(amount, words):
    assert f"Kraken {words} than Bybit" == writer.ALERT_TEXT["price_gap"]({"amount": amount})


def test_alerts_in_the_same_millisecond_stay_separate():
    row = {"window_end": "2026-12-15 18:08:00", "kind": "large_trade", "source": "bybit",
           "base": "BTC", "side": "Buy", "amount": 5000.0}
    first, second = (writer.to_point("flink-alerts", row, n).to_line_protocol() for n in (1, 2))
    assert first != second


def test_direct_job_writes_the_same_rows_as_the_kafka_version():
    pytest.importorskip("pyflink")
    direct = importlib.import_module("pyflink_direct")
    when = datetime(2026, 12, 15, 18, 8)
    gap = {"window_end": when, "base": "ETH", "spread_bps": -8.5}
    assert direct.to_line("flink_spread", gap) == \
        writer.to_point("flink-spread-1m", {**gap, "window_end": str(when)}).to_line_protocol()
    alert = {"window_end": when, "kind": "price_gap", "source": "both", "base": "ETH", "side": None, "amount": -21.0}
    assert direct.alert_text("price_gap", None, -21.0) == writer.ALERT_TEXT["price_gap"](alert)
    assert direct.to_line("flink_alerts", alert) == direct.to_line("flink_alerts", alert)


def bars(seed=1, minutes=60):
    rng = np.random.default_rng(seed)
    rows = []
    for source in ("bybit", "kraken"):
        for coin in features.COINS:
            price = 100 * np.exp(np.cumsum(rng.normal(0, 1e-4, minutes * 12)))
            for i, p in enumerate(price):
                rows.append((source, coin, 1_797_336_000 + 5 * i, p, p, p * 1.0001, p * 0.9999,
                             4, 2, 1.0, p, p / 2, p / 3))
    return pd.DataFrame(rows, columns=["source", "base", "t", "open", "close", "high", "low",
                                       "trades", "buys", "qty", "usd", "buy_usd", "max_usd"])


def test_features_never_use_the_future():
    """Changing every bar after a moment must not change any feature before it."""
    data = bars()
    cut = int(data.t.min()) + 40 * 60
    changed = data.copy()
    later = changed.t >= cut
    changed.loc[later, ["open", "close", "high", "low", "usd", "buy_usd", "max_usd"]] *= 1.5
    before, after = features.build(data, "kraken"), features.build(changed, "kraken")
    names = features.feature_names(before)
    a = before[before.time <= cut].set_index(["time", "base"])[names]
    b = after[after.time <= cut].set_index(["time", "base"])[names]
    both = a.index.intersection(b.index)
    assert len(both) > 100
    pd.testing.assert_frame_equal(a.loc[both], b.loc[both])


def test_label_is_the_price_one_minute_later():
    data = bars()
    d = features.build(data, "bybit", horizon=60)
    price = data[(data.source == "bybit") & (data.base == "BTC")].set_index("t")["close"]
    row = d[d.base == "BTC"].iloc[10]
    now, later = price[row.time - features.STEP], price[row.time - features.STEP + 60]
    assert row.y == int(later > now)


def test_money_question_compares_the_next_minute_with_this_one():
    d = features.build(bars(), "kraken", target="money")
    assert len(d) and (d.y == (d.usd_next > d.usd_now)).all()
    assert not {"usd_now", "usd_next", "y"} & set(features.feature_names(d))
