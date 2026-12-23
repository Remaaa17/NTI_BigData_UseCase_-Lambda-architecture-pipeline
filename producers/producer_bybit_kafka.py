#!/usr/bin/env python3
"""
Bybit WebSocket Producer -> direct to Kafka
One normalized JSON line per trade. Auto-reconnects.
"""
import asyncio
import json
import os
import sys
import time

import websockets
from kafka import KafkaProducer

URL = "wss://stream.bybit.com/v5/public/spot"
# Only pairs that also exist on Kraken. Spot allows max 10 args per subscribe request.
SYMBOLS = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,ADAUSDT,DOGEUSDT").split(",")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crypto-trades-bybit")
RECONNECT_DELAY = 5
NAME = "Bybit"
PING_EVERY = 20
IDLE_TIMEOUT = 30


def make_producer():
    """Retry until Kafka is reachable."""
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks=1,
                linger_ms=20,
                retries=5,
                max_in_flight_requests_per_connection=1,
                max_block_ms=5000,   # never freeze the event loop for long
            )
        except Exception as e:   # broker not up yet (exception class differs between kafka-python versions)
            print(f"[{NAME}] Kafka not ready at {KAFKA_BROKER} ({type(e).__name__}), retrying in 3s...", flush=True)
            time.sleep(3)


def normalize(trade):
    """Bybit trade -> common format shared with the Kraken producer."""
    sym = trade["s"]
    quote = next((q for q in ("USDT", "USDC", "USD") if sym.endswith(q)), sym[-3:])
    return {
        "source": "bybit",
        "symbol": sym,
        "base": sym[: -len(quote)],                  # BTCUSDT -> BTC (join key)
        "quote": quote,
        "price": float(trade["p"]),
        "quantity": float(trade["v"]),
        "side": trade["S"],                          # already "Buy"/"Sell"
        "timestamp": int(trade["T"]),                # trade time, epoch ms UTC
        "trade_id": str(trade.get("i", "")),
        "event_time": int(time.time() * 1000),
    }


class BybitProducer:
    def __init__(self):
        self.trades_count = 0
        self.start_time = time.time()
        self.kafka_producer = make_producer()
        print(f"[{NAME}] Connected to Kafka at {KAFKA_BROKER}, topic {KAFKA_TOPIC}", flush=True)

    async def connect_and_stream(self):
        while True:
            try:
                print(f"[Bybit] Connecting to {URL}...", flush=True)
                async with websockets.connect(URL, ping_interval=None) as ws:
                    await ws.send(json.dumps({
                        "op": "subscribe",
                        "args": [f"publicTrade.{s}" for s in SYMBOLS],
                    }))
                    print(f"[Bybit] Subscribe sent for {len(SYMBOLS)} symbols", flush=True)

                    last_ping = last_msg = time.time()   # reset on every (re)connect
                    while True:
                        if time.time() - last_ping > PING_EVERY:
                            await ws.send(json.dumps({"op": "ping"}))
                            last_ping = time.time()
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=5)
                            last_msg = time.time()
                            await self.handle_message(msg)
                        except asyncio.TimeoutError:
                            if time.time() - last_msg > IDLE_TIMEOUT:
                                raise ConnectionError(f"no data for {IDLE_TIMEOUT}s")
            except Exception as e:
                print(f"[Bybit] Connection error: {e}", flush=True)
                print(f"[Bybit] Reconnecting in {RECONNECT_DELAY}s...", flush=True)
                await asyncio.sleep(RECONNECT_DELAY)

    async def handle_message(self, msg):
        try:
            data = json.loads(msg)
        except json.JSONDecodeError as e:
            print(f"[Bybit] JSON decode error: {e}", flush=True)
            return

        if data.get("op") == "subscribe":
            if not data.get("success"):
                print(f"[Bybit] SUBSCRIBE FAILED: {data.get('ret_msg')}", flush=True)
            return
        if data.get("op") in ("ping", "pong") or data.get("ret_msg") == "pong":
            return

        if data.get("topic", "").startswith("publicTrade"):
            for trade in data.get("data", []):
                self.send_to_kafka(trade)

    def send_to_kafka(self, trade):
        try:
            entry = normalize(trade)
            self.kafka_producer.send(KAFKA_TOPIC, key=entry["base"], value=entry)

            self.trades_count += 1
            if self.trades_count % 100 == 0:
                elapsed = time.time() - self.start_time
                print(f"[Bybit] Trades: {self.trades_count}, Rate: {self.trades_count / elapsed:.1f}/s", flush=True)
        except Exception as e:
            print(f"[Bybit] Kafka send error: {e} | Trade: {trade}", flush=True)


async def main():
    print(f"[Bybit] Starting Kafka producer", flush=True)
    await BybitProducer().connect_and_stream()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[Bybit] Shutting down...", flush=True)
        sys.exit(0)
