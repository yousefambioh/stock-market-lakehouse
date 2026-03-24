"""
Flink Stream Consumer — Stock Market Lakehouse Pipeline
========================================================
Consumes 3 Kafka topics in parallel:
  stock_trades    → enriched with VWAP, moving avg, volatility flag
  stock_quotes    → stored for spread analysis
  stock_orderbook → stored for market depth analysis

Writes enriched records to PostgreSQL raw layer.
dbt handles transformation to staging + marts.
"""

import json
import time
import logging
import os
import threading
import psycopg2
import psycopg2.extras
from datetime import datetime, timezone
from collections import defaultdict, deque
from kafka import KafkaConsumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [FLINK-CONSUMER] %(levelname)s — %(message)s"
)
logger = logging.getLogger(__name__)

KAFKA_BROKER   = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_TRADES   = os.getenv("TOPIC_TRADES", "stock_trades")
TOPIC_QUOTES   = os.getenv("TOPIC_QUOTES", "stock_quotes")
TOPIC_ORDERBOOK = os.getenv("TOPIC_ORDERBOOK", "stock_orderbook")
PG_HOST        = os.getenv("PG_HOST", "localhost")
PG_DB          = os.getenv("PG_DB", "stock_market")
PG_USER        = os.getenv("PG_USER", "lakehouse")
PG_PASS        = os.getenv("PG_PASS", "lakehouse")

# In-memory rolling windows for enrichment
_price_window:  dict[str, deque] = defaultdict(lambda: deque(maxlen=20))
_volume_window: dict[str, deque] = defaultdict(lambda: deque(maxlen=20))


def pg_connect():
    for attempt in range(10):
        try:
            conn = psycopg2.connect(
                host=PG_HOST, dbname=PG_DB,
                user=PG_USER, password=PG_PASS
            )
            conn.autocommit = True
            logger.info("✅ PostgreSQL connected")
            return conn
        except Exception as e:
            logger.warning(f"PG connect attempt {attempt+1}/10: {e}")
            time.sleep(5)
    raise RuntimeError("Cannot connect to PostgreSQL")


def enrich_trade(trade: dict) -> dict:
    """Add VWAP, moving average, volatility flag, and price change."""
    ticker = trade["ticker"]
    price  = trade["price"]
    volume = trade["volume"]

    _price_window[ticker].append(price)
    _volume_window[ticker].append(volume)

    prices  = list(_price_window[ticker])
    volumes = list(_volume_window[ticker])

    # Volume-Weighted Average Price (VWAP)
    total_value  = sum(p * v for p, v in zip(prices, volumes))
    total_volume = sum(volumes)
    vwap = round(total_value / total_volume, 2) if total_volume else price

    # Simple moving average (20-period)
    sma_20 = round(sum(prices) / len(prices), 2)

    # Volatility flag: price > 2 std devs from mean
    if len(prices) >= 5:
        mean = sum(prices) / len(prices)
        std  = (sum((p - mean) ** 2 for p in prices) / len(prices)) ** 0.5
        is_volatile = abs(price - mean) > 2 * std
    else:
        std = 0.0
        is_volatile = False

    # Price change from previous
    price_change_pct = 0.0
    if len(prices) >= 2:
        prev = prices[-2]
        price_change_pct = round((price - prev) / prev * 100, 4)

    trade.update({
        "vwap":             vwap,
        "sma_20":           sma_20,
        "price_std":        round(std, 4),
        "is_volatile":      is_volatile,
        "price_change_pct": price_change_pct,
        "processed_at":     datetime.now(timezone.utc).isoformat(),
    })
    return trade


# ─── Database Writers ─────────────────────────────────────────────────────────

def insert_trades(conn, batch: list[dict]):
    if not batch:
        return
    sql = """
        INSERT INTO raw.stock_trades (
            trade_id, ticker, sector, price, volume, trade_value,
            exchange, trade_condition, is_uptick, market_session,
            vwap, sma_20, price_std, is_volatile, price_change_pct,
            event_timestamp, processed_at
        ) VALUES (
            %(trade_id)s, %(ticker)s, %(sector)s, %(price)s, %(volume)s,
            %(trade_value)s, %(exchange)s, %(trade_condition)s, %(is_uptick)s,
            %(market_session)s, %(vwap)s, %(sma_20)s, %(price_std)s,
            %(is_volatile)s, %(price_change_pct)s,
            %(timestamp)s, %(processed_at)s
        ) ON CONFLICT (trade_id) DO NOTHING;
    """
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, batch, page_size=100)
    logger.info(f"  ✓ Inserted {len(batch)} trades")


def insert_quotes(conn, batch: list[dict]):
    if not batch:
        return
    sql = """
        INSERT INTO raw.stock_quotes (
            quote_id, ticker, sector, bid_price, ask_price,
            bid_size, ask_size, spread, spread_bps, mid_price,
            exchange, event_timestamp
        ) VALUES (
            %(quote_id)s, %(ticker)s, %(sector)s, %(bid_price)s, %(ask_price)s,
            %(bid_size)s, %(ask_size)s, %(spread)s, %(spread_bps)s, %(mid_price)s,
            %(exchange)s, %(timestamp)s
        ) ON CONFLICT (quote_id) DO NOTHING;
    """
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, batch, page_size=100)
    logger.info(f"  ✓ Inserted {len(quotes_batch)} quotes")


def insert_orderbook(conn, batch: list[dict]):
    if not batch:
        return
    sql = """
        INSERT INTO raw.stock_orderbook (
            ticker, best_bid, best_ask, total_bid_depth,
            total_ask_depth, imbalance, event_timestamp
        ) VALUES (
            %(ticker)s, %(best_bid)s, %(best_ask)s, %(total_bid_depth)s,
            %(total_ask_depth)s, %(imbalance)s, %(timestamp)s
        );
    """
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(cur, sql, batch, page_size=100)


# ─── Topic Consumers ──────────────────────────────────────────────────────────

def consume_trades(conn):
    consumer = KafkaConsumer(
        TOPIC_TRADES,
        bootstrap_servers=KAFKA_BROKER,
        group_id="flink-trades-consumer",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    logger.info(f"📊 Consuming from {TOPIC_TRADES}...")
    batch = []
    for msg in consumer:
        try:
            trade = enrich_trade(msg.value)
            batch.append(trade)
            if len(batch) >= 50:
                insert_trades(conn, batch)
                batch = []
        except Exception as e:
            logger.error(f"Trade processing error: {e}")


def consume_quotes(conn):
    consumer = KafkaConsumer(
        TOPIC_QUOTES,
        bootstrap_servers=KAFKA_BROKER,
        group_id="flink-quotes-consumer",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    logger.info(f"💬 Consuming from {TOPIC_QUOTES}...")
    batch = []
    for msg in consumer:
        try:
            batch.append(msg.value)
            if len(batch) >= 50:
                insert_quotes(conn, batch)
                batch = []
        except Exception as e:
            logger.error(f"Quote processing error: {e}")


def consume_orderbook(conn):
    consumer = KafkaConsumer(
        TOPIC_ORDERBOOK,
        bootstrap_servers=KAFKA_BROKER,
        group_id="flink-orderbook-consumer",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    logger.info(f"📖 Consuming from {TOPIC_ORDERBOOK}...")
    batch = []
    for msg in consumer:
        try:
            batch.append(msg.value)
            if len(batch) >= 20:
                insert_orderbook(conn, batch)
                batch = []
        except Exception as e:
            logger.error(f"Orderbook processing error: {e}")


def main():
    time.sleep(20)   # wait for Kafka + Postgres to be ready
    conn = pg_connect()

    logger.info("🚀 Starting 3 parallel consumer threads...")
    threads = [
        threading.Thread(target=consume_trades,    args=(conn,), daemon=True),
        threading.Thread(target=consume_quotes,    args=(conn,), daemon=True),
        threading.Thread(target=consume_orderbook, args=(conn,), daemon=True),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


if __name__ == "__main__":
    main()
