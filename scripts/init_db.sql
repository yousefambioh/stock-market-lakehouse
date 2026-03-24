-- ============================================================
-- Stock Market Lakehouse — PostgreSQL Schema
-- Layers: raw → staging → marts
-- ============================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- ─── RAW: Trades ──────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS raw.stock_trades (
    id                  SERIAL PRIMARY KEY,
    trade_id            VARCHAR(30) UNIQUE NOT NULL,
    ticker              VARCHAR(10) NOT NULL,
    sector              VARCHAR(50),
    price               NUMERIC(12, 2) NOT NULL,
    volume              INTEGER NOT NULL,
    trade_value         NUMERIC(18, 2),
    exchange            VARCHAR(20),
    trade_condition     VARCHAR(5),
    is_uptick           BOOLEAN,
    market_session      VARCHAR(20),
    -- Enriched by Flink
    vwap                NUMERIC(12, 2),
    sma_20              NUMERIC(12, 2),
    price_std           NUMERIC(10, 4),
    is_volatile         BOOLEAN DEFAULT FALSE,
    price_change_pct    NUMERIC(10, 4),
    event_timestamp     TIMESTAMP WITH TIME ZONE,
    processed_at        TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- ─── RAW: Quotes ──────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS raw.stock_quotes (
    id                  SERIAL PRIMARY KEY,
    quote_id            VARCHAR(30) UNIQUE NOT NULL,
    ticker              VARCHAR(10) NOT NULL,
    sector              VARCHAR(50),
    bid_price           NUMERIC(12, 2),
    ask_price           NUMERIC(12, 2),
    bid_size            INTEGER,
    ask_size            INTEGER,
    spread              NUMERIC(8, 4),
    spread_bps          NUMERIC(8, 2),
    mid_price           NUMERIC(12, 2),
    exchange            VARCHAR(20),
    event_timestamp     TIMESTAMP WITH TIME ZONE,
    ingested_at         TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- ─── RAW: Order Book ──────────────────────────────────────────
CREATE TABLE IF NOT EXISTS raw.stock_orderbook (
    id                  SERIAL PRIMARY KEY,
    ticker              VARCHAR(10) NOT NULL,
    best_bid            NUMERIC(12, 2),
    best_ask            NUMERIC(12, 2),
    total_bid_depth     INTEGER,
    total_ask_depth     INTEGER,
    imbalance           NUMERIC(6, 3),
    event_timestamp     TIMESTAMP WITH TIME ZONE,
    ingested_at         TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- ─── STAGING: Clean Trades View ───────────────────────────────
CREATE OR REPLACE VIEW staging.stg_trades AS
SELECT
    trade_id,
    ticker,
    sector,
    price,
    volume,
    trade_value,
    exchange,
    UPPER(trade_condition)                      AS trade_condition,
    is_uptick,
    market_session,
    vwap,
    sma_20,
    price_std,
    is_volatile,
    ROUND(price_change_pct::NUMERIC, 4)         AS price_change_pct,
    CASE
        WHEN price_change_pct > 0  THEN 'up'
        WHEN price_change_pct < 0  THEN 'down'
        ELSE 'flat'
    END                                         AS price_direction,
    ROUND((price - vwap) / NULLIF(vwap, 0) * 100, 4) AS price_vs_vwap_pct,
    event_timestamp,
    DATE(event_timestamp AT TIME ZONE 'UTC')    AS trade_date,
    EXTRACT(HOUR FROM event_timestamp AT TIME ZONE 'UTC')::INT AS trade_hour,
    processed_at
FROM raw.stock_trades
WHERE
    price > 0
    AND volume > 0
    AND trade_id IS NOT NULL;

-- ─── MART: Ticker 1-Min OHLCV ─────────────────────────────────
CREATE MATERIALIZED VIEW IF NOT EXISTS marts.ticker_ohlcv_1min AS
SELECT
    ticker,
    sector,
    DATE_TRUNC('minute', event_timestamp AT TIME ZONE 'UTC') AS candle_time,
    FIRST_VALUE(price)  OVER w                               AS open_price,
    MAX(price)          OVER w                               AS high_price,
    MIN(price)          OVER w                               AS low_price,
    LAST_VALUE(price)   OVER w                               AS close_price,
    SUM(volume)         OVER w                               AS total_volume,
    SUM(trade_value)    OVER w                               AS total_value,
    COUNT(*)            OVER w                               AS trade_count,
    AVG(vwap)           OVER w                               AS avg_vwap,
    SUM(CASE WHEN is_uptick THEN 1 ELSE 0 END) OVER w        AS upticks,
    SUM(CASE WHEN NOT is_uptick THEN 1 ELSE 0 END) OVER w    AS downticks
FROM staging.stg_trades
WINDOW w AS (
    PARTITION BY ticker, DATE_TRUNC('minute', event_timestamp AT TIME ZONE 'UTC')
    ORDER BY event_timestamp
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
);

-- ─── MART: Sector Summary ─────────────────────────────────────
CREATE MATERIALIZED VIEW IF NOT EXISTS marts.sector_summary AS
SELECT
    sector,
    trade_date,
    COUNT(DISTINCT ticker)                          AS tickers_traded,
    COUNT(*)                                        AS total_trades,
    ROUND(SUM(trade_value)::NUMERIC, 2)             AS total_volume_usd,
    ROUND(AVG(price)::NUMERIC, 2)                   AS avg_price,
    ROUND(AVG(price_change_pct)::NUMERIC, 4)        AS avg_price_change_pct,
    COUNT(*) FILTER (WHERE is_volatile)             AS volatile_trades,
    ROUND(
        COUNT(*) FILTER (WHERE is_volatile)::NUMERIC /
        NULLIF(COUNT(*), 0) * 100, 2
    )                                               AS volatility_rate_pct
FROM staging.stg_trades
GROUP BY sector, trade_date;

-- ─── MART: Ticker Daily Stats ─────────────────────────────────
CREATE MATERIALIZED VIEW IF NOT EXISTS marts.ticker_daily_stats AS
SELECT
    ticker,
    sector,
    trade_date,
    COUNT(*)                                        AS total_trades,
    ROUND(MIN(price)::NUMERIC, 2)                   AS day_low,
    ROUND(MAX(price)::NUMERIC, 2)                   AS day_high,
    ROUND(AVG(price)::NUMERIC, 2)                   AS avg_price,
    ROUND(AVG(vwap)::NUMERIC, 2)                    AS avg_vwap,
    ROUND(AVG(sma_20)::NUMERIC, 2)                  AS avg_sma20,
    SUM(volume)                                     AS total_volume,
    ROUND(SUM(trade_value)::NUMERIC, 2)             AS total_value_usd,
    ROUND(AVG(price_change_pct)::NUMERIC, 4)        AS avg_price_change_pct,
    ROUND(MAX(ABS(price_change_pct))::NUMERIC, 4)   AS max_swing_pct,
    COUNT(*) FILTER (WHERE is_volatile)             AS volatile_ticks,
    COUNT(*) FILTER (WHERE is_uptick)               AS upticks,
    COUNT(*) FILTER (WHERE NOT is_uptick)           AS downticks,
    ROUND(
        COUNT(*) FILTER (WHERE is_uptick)::NUMERIC /
        NULLIF(COUNT(*), 0) * 100, 1
    )                                               AS uptick_ratio_pct
FROM staging.stg_trades
GROUP BY ticker, sector, trade_date;

-- ─── MART: Exchange Analysis ──────────────────────────────────
CREATE MATERIALIZED VIEW IF NOT EXISTS marts.exchange_stats AS
SELECT
    exchange,
    trade_date,
    COUNT(*)                                        AS total_trades,
    COUNT(DISTINCT ticker)                          AS unique_tickers,
    ROUND(SUM(trade_value)::NUMERIC, 2)             AS total_volume_usd,
    ROUND(AVG(volume)::NUMERIC, 0)                  AS avg_trade_size
FROM staging.stg_trades
GROUP BY exchange, trade_date;

-- ─── Indexes for performance ──────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_trades_ticker     ON raw.stock_trades (ticker);
CREATE INDEX IF NOT EXISTS idx_trades_timestamp  ON raw.stock_trades (event_timestamp);
CREATE INDEX IF NOT EXISTS idx_trades_sector     ON raw.stock_trades (sector);
CREATE INDEX IF NOT EXISTS idx_quotes_ticker     ON raw.stock_quotes (ticker);
CREATE INDEX IF NOT EXISTS idx_orderbook_ticker  ON raw.stock_orderbook (ticker);
