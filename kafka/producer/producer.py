"""
Stock Market Kafka Producer
============================
Simulates 3 real-time Kafka topics:
  - stock_trades    : individual trade executions (price, volume, exchange)
  - stock_quotes    : bid/ask spread updates
  - stock_orderbook : top-of-book order book snapshots

Stocks: 20 real S&P 500 tickers with realistic price ranges & volatility
"""

import json
import time
import random
import logging
import os
from datetime import datetime, timezone
from kafka import KafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s — %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BROKER  = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_TRADES  = os.getenv("TOPIC_TRADES", "stock_trades")
TOPIC_QUOTES  = os.getenv("TOPIC_QUOTES", "stock_quotes")
TOPIC_ORDERBOOK = os.getenv("TOPIC_ORDERBOOK", "stock_orderbook")
INTERVAL_MS   = int(os.getenv("INTERVAL_MS", 500))

# Realistic S&P 500 stocks: ticker → (base_price, volatility, sector)
STOCKS = {
    "AAPL":  (185.50, 0.012, "Technology"),
    "MSFT":  (378.90, 0.011, "Technology"),
    "GOOGL": (140.25, 0.013, "Technology"),
    "AMZN":  (178.60, 0.015, "Consumer"),
    "NVDA":  (495.30, 0.022, "Technology"),
    "META":  (325.40, 0.018, "Technology"),
    "TSLA":  (245.80, 0.028, "Automotive"),
    "JPM":   (196.70, 0.010, "Finance"),
    "V":     (258.40, 0.009, "Finance"),
    "JNJ":   (158.20, 0.007, "Healthcare"),
    "WMT":   (162.30, 0.008, "Consumer"),
    "PG":    (148.90, 0.006, "Consumer"),
    "XOM":   (108.50, 0.014, "Energy"),
    "BAC":   (34.20,  0.012, "Finance"),
    "HD":    (342.10, 0.010, "Retail"),
    "CVX":   (158.40, 0.013, "Energy"),
    "LLY":   (628.50, 0.016, "Healthcare"),
    "ABBV":  (162.80, 0.011, "Healthcare"),
    "KO":    (58.90,  0.005, "Consumer"),
    "PEP":   (172.40, 0.006, "Consumer"),
}

EXCHANGES   = ["NYSE", "NASDAQ", "BATS", "IEX", "EDGX"]
TRADE_CONDS = ["@", "F", "I", "X", "T"]  # standard trade condition codes

# Track last prices for realistic price walk
_last_prices = {ticker: data[0] for ticker, data in STOCKS.items()}


def next_price(ticker: str) -> float:
    """Geometric Brownian Motion price simulation."""
    base_price, volatility, _ = STOCKS[ticker]
    last = _last_prices[ticker]
    change_pct = random.gauss(0, volatility)
    # Mean reversion: nudge back toward base if too far
    reversion = (base_price - last) / base_price * 0.005
    new_price = last * (1 + change_pct + reversion)
    new_price = max(new_price, base_price * 0.5)   # floor
    _last_prices[ticker] = round(new_price, 2)
    return _last_prices[ticker]


def generate_trade(ticker: str) -> dict:
    price  = next_price(ticker)
    volume = random.randint(100, 50000)
    _, _, sector = STOCKS[ticker]
    return {
        "event_type":   "trade",
        "trade_id":     f"TRD-{random.randint(10**9, 10**10)}",
        "ticker":       ticker,
        "sector":       sector,
        "price":        price,
        "volume":       volume,
        "trade_value":  round(price * volume, 2),
        "exchange":     random.choice(EXCHANGES),
        "trade_condition": random.choice(TRADE_CONDS),
        "is_uptick":    price >= _last_prices.get(ticker, price),
        "timestamp":    datetime.now(timezone.utc).isoformat(),
        "market_session": get_market_session(),
    }


def generate_quote(ticker: str) -> dict:
    price     = _last_prices[ticker]
    spread    = round(random.uniform(0.01, 0.15), 2)
    bid       = round(price - spread / 2, 2)
    ask       = round(price + spread / 2, 2)
    bid_size  = random.randint(1, 500) * 100
    ask_size  = random.randint(1, 500) * 100
    _, _, sector = STOCKS[ticker]
    return {
        "event_type":  "quote",
        "quote_id":    f"QT-{random.randint(10**9, 10**10)}",
        "ticker":      ticker,
        "sector":      sector,
        "bid_price":   bid,
        "ask_price":   ask,
        "bid_size":    bid_size,
        "ask_size":    ask_size,
        "spread":      round(ask - bid, 2),
        "spread_bps":  round((ask - bid) / price * 10000, 1),
        "mid_price":   round((bid + ask) / 2, 2),
        "exchange":    random.choice(EXCHANGES),
        "timestamp":   datetime.now(timezone.utc).isoformat(),
    }


def generate_orderbook(ticker: str) -> dict:
    price = _last_prices[ticker]

    def level(offset_pct, size_range):
        p = round(price * (1 + offset_pct), 2)
        return {"price": p, "size": random.randint(*size_range) * 100}

    bids = [level(-i * 0.001, (1, 300)) for i in range(1, 6)]
    asks = [level( i * 0.001, (1, 300)) for i in range(1, 6)]

    return {
        "event_type":   "orderbook",
        "ticker":       ticker,
        "bids":         bids,
        "asks":         asks,
        "best_bid":     bids[0]["price"],
        "best_ask":     asks[0]["price"],
        "total_bid_depth": sum(b["size"] for b in bids),
        "total_ask_depth": sum(a["size"] for a in asks),
        "imbalance":    round(
            sum(b["size"] for b in bids) /
            (sum(b["size"] for b in bids) + sum(a["size"] for a in asks)), 3
        ),
        "timestamp":    datetime.now(timezone.utc).isoformat(),
    }


def get_market_session() -> str:
    hour = datetime.now().hour
    if 4 <= hour < 9:    return "pre_market"
    if 9 <= hour < 16:   return "regular"
    if 16 <= hour < 20:  return "after_hours"
    return "closed"


def connect_producer() -> KafkaProducer:
    for attempt in range(15):
        try:
            p = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=3,
                compression_type="gzip",
            )
            logger.info(f"✅ Connected to Kafka at {KAFKA_BROKER}")
            return p
        except Exception as e:
            logger.warning(f"Attempt {attempt+1}/15: {e} — retrying in 5s...")
            time.sleep(5)
    raise RuntimeError("Could not connect to Kafka")


def main():
    producer = connect_producer()
    tickers  = list(STOCKS.keys())
    total    = 0

    logger.info(f"🚀 Streaming {len(tickers)} stocks to Kafka — interval: {INTERVAL_MS}ms")
    logger.info(f"   Topics: {TOPIC_TRADES} | {TOPIC_QUOTES} | {TOPIC_ORDERBOOK}")

    while True:
        ticker = random.choice(tickers)

        # Every tick: always produce a trade + quote
        trade = generate_trade(ticker)
        producer.send(TOPIC_TRADES, key=ticker, value=trade)

        quote = generate_quote(ticker)
        producer.send(TOPIC_QUOTES, key=ticker, value=quote)

        # Every 5th tick: produce orderbook snapshot
        if total % 5 == 0:
            ob = generate_orderbook(ticker)
            producer.send(TOPIC_ORDERBOOK, key=ticker, value=ob)

        total += 1
        if total % 200 == 0:
            producer.flush()
            logger.info(f"📈 {total:,} events streamed | Last: {ticker} @ ${_last_prices[ticker]}")

        time.sleep(INTERVAL_MS / 1000)


if __name__ == "__main__":
    main()
