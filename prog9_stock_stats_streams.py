"""
Program 9: Kafka Streams application that calculates REAL-TIME STOCK MARKET
STATISTICS - minimum, maximum and average price per stock symbol.

Topology (consume -> aggregate -> produce):
    stock-prices  --->  [groupBy symbol / aggregate min, max, avg]  --->  stock-stats

Run (two terminals):
  python prog9_stock_stats_streams.py              -> the streams application
  python prog9_stock_stats_streams.py --produce    -> simulated stock price feed
"""
import json
import random
import sys
import time
from datetime import datetime
from confluent_kafka import Consumer, Producer
import config

BASE_PRICES = {"INFY": 1500.0, "TCS": 3800.0, "RELIANCE": 2900.0, "HDFC": 1650.0}


def produce_prices():
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
    prices = dict(BASE_PRICES)
    print(f"Sending stock prices to '{config.STOCK_TOPIC}' ... Ctrl+C to stop")
    try:
        while True:
            symbol = random.choice(list(prices))
            prices[symbol] = round(prices[symbol] * random.uniform(0.98, 1.02), 2)
            tick = {"symbol": symbol, "price": prices[symbol],
                    "timestamp": datetime.now().isoformat(timespec="seconds")}
            producer.produce(config.STOCK_TOPIC, key=symbol.encode(), value=json.dumps(tick).encode())
            producer.poll(0)
            print("Sent:", tick)
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()


def run_stream():
    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": "stock-stats-app",
        "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
    consumer.subscribe([config.STOCK_TOPIC])

    # state store: symbol -> {min, max, sum, count}
    stats = {}
    print(f"Stock stats app: '{config.STOCK_TOPIC}' -> '{config.STOCK_STATS_TOPIC}'. Ctrl+C to stop\n")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            tick = json.loads(msg.value())
            symbol, price = tick["symbol"], float(tick["price"])

            s = stats.setdefault(symbol, {"min": price, "max": price, "sum": 0.0, "count": 0})
            s["min"] = min(s["min"], price)
            s["max"] = max(s["max"], price)
            s["sum"] += price
            s["count"] += 1

            result = {
                "symbol": symbol,
                "last": price,
                "min": s["min"],
                "max": s["max"],
                "avg": round(s["sum"] / s["count"], 2),
                "count": s["count"],
            }
            producer.produce(config.STOCK_STATS_TOPIC, key=symbol.encode(),
                             value=json.dumps(result).encode())
            producer.poll(0)
            print(f"{symbol:9s} last={price:9.2f}  min={result['min']:9.2f}  "
                  f"max={result['max']:9.2f}  avg={result['avg']:9.2f}  n={result['count']}")
    except KeyboardInterrupt:
        print("\nStopping stock stats app.")
    finally:
        producer.flush()
        consumer.close()


if __name__ == "__main__":
    if "--produce" in sys.argv:
        produce_prices()
    else:
        run_stream()
