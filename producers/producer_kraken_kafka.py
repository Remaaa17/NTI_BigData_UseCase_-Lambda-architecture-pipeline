#!/usr/bin/env python3
"""
Kraken WebSocket Producer -> direct to Kafka
One normalized JSON line per trade. Auto-reconnects.
"""
import asyncio
import json
import os
import sys
import time
from datetime import datetime

import websockets
from kafka import KafkaProducer

URL = "wss://ws.kraken.com/v2"
SYMBOLS = os.getenv("SYMBOLS", "BTC/USD,ETH/USD,SOL/USD,XRP/USD,ADA/USD,DOGE/USD").split(",")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crypto-trades-kraken")
RECONNECT_DELAY = 5
NAME = "Kraken"
IDLE_TIMEOUT = 60  # reconnect if nothing (not even heartbeats) arrives for this long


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
    """Kraken trade -> common format shared with the Bybit producer."""
    base, quote = trade["symbol"].split("/")
    ts = datetime.fromisoformat(trade["timestamp"].replace("Z", "+00:00"))
    return {
        "source": "kraken",
        "symbol": base + quote,                      # BTC/USD -> BTCUSD
        "base": base,                                # join key for the Kraken-vs-Bybit spread
        "quote": quote,
        "price": float(trade["price"]),
        "quantity": float(trade["qty"]),
        "side": trade["side"].capitalize(),          # buy -> Buy
        "timestamp": int(ts.timestamp() * 1000),     # trade time, epoch ms UTC
        "trade_id": str(trade.get("trade_id", "")),
        "event_time": int(time.time() * 1000),       # time we received it
    }


class KrakenProducer:
    def __init__(self):
        self.trades_count = 0
        self.start_time = time.time()
        self.kafka_producer = make_producer()
        print(f"[{NAME}] Connected to Kafka at {KAFKA_BROKER}, topic {KAFKA_TOPIC}", flush=True)

    async def connect_and_stream(self):
        while True:
            try:
                print(f"[Kraken] Connecting to {URL}...", flush=True)
                async with websockets.connect(URL, ping_interval=None) as ws:
                    await ws.send(json.dumps({
                        "method": "subscribe",
                        "params": {"channel": "trade", "symbol": SYMBOLS},
                    }))
                    print(f"[Kraken] Subscribe sent for {len(SYMBOLS)} symbols", flush=True)

                    last_msg = time.time()
                    while True:
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=10)
                            last_msg = time.time()
                            await self.handle_message(msg)
                        except asyncio.TimeoutError:
                            if time.time() - last_msg > IDLE_TIMEOUT:
                                raise ConnectionError(f"no data for {IDLE_TIMEOUT}s")
            except Exception as e:
                print(f"[Kraken] Connection error: {e}", flush=True)
                print(f"[Kraken] Reconnecting in {RECONNECT_DELAY}s...", flush=True)
                await asyncio.sleep(RECONNECT_DELAY)

    async def handle_message(self, msg):
        try:
            data = json.loads(msg)
        except json.JSONDecodeError as e:
            print(f"[Kraken] JSON decode error: {e}", flush=True)
            return

        if data.get("method") == "subscribe":
            if data.get("success"):
                print(f"[Kraken] Subscribed: {data.get('result', {}).get('symbol', '?')}", flush=True)
            else:
                print(f"[Kraken] SUBSCRIBE FAILED: {data.get('error')}", flush=True)
            return

        if data.get("channel") == "trade":
            # The first message per symbol is a snapshot of recent OLD trades: skip it
            if data.get("type") == "snapshot":
                return
            for trade in data.get("data", []):
                self.send_to_kafka(trade)

    def send_to_kafka(self, trade):
        try:
            entry = normalize(trade)
            self.kafka_producer.send(KAFKA_TOPIC, key=entry["base"], value=entry)

            self.trades_count += 1
            if self.trades_count % 50 == 0:
                elapsed = time.time() - self.start_time
                print(f"[Kraken] Trades: {self.trades_count}, Rate: {self.trades_count / elapsed:.1f}/s", flush=True)
        except Exception as e:
            print(f"[Kraken] Kafka send error: {e} | Trade: {trade}", flush=True)


async def main():
    print(f"[Kraken] Starting Kafka producer", flush=True)
    await KrakenProducer().connect_and_stream()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[Kraken] Shutting down...", flush=True)
        sys.exit(0)
