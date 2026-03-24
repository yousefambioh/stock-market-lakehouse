-- models/marts/mart_ticker_daily.sql
-- Daily OHLCV + performance metrics per ticker → powers Superset charts

WITH trades AS (
    SELECT * FROM {{ ref('stg_trades') }}
),

daily AS (
    SELECT
        ticker,
        sector,
        trade_date,
        COUNT(*)                                              AS total_trades,
        ROUND(MIN(price)::NUMERIC, 2)                         AS day_low,
        ROUND(MAX(price)::NUMERIC, 2)                         AS day_high,
        ROUND(AVG(price)::NUMERIC, 2)                         AS avg_price,
        ROUND(AVG(vwap)::NUMERIC, 2)                          AS avg_vwap,
        ROUND(AVG(sma_20)::NUMERIC, 2)                        AS avg_sma20,
        SUM(volume)                                           AS total_volume,
        ROUND(SUM(trade_value)::NUMERIC, 2)                   AS total_value_usd,
        ROUND(AVG(price_change_pct)::NUMERIC, 4)              AS avg_price_change_pct,
        ROUND(MAX(ABS(price_change_pct))::NUMERIC, 4)         AS max_swing_pct,
        COUNT(*) FILTER (WHERE is_volatile)                   AS volatile_ticks,
        COUNT(*) FILTER (WHERE is_uptick)                     AS upticks,
        COUNT(*) FILTER (WHERE NOT is_uptick)                 AS downticks,
        ROUND(
            COUNT(*) FILTER (WHERE is_uptick)::NUMERIC /
            NULLIF(COUNT(*), 0) * 100, 1
        )                                                     AS uptick_ratio_pct,
        ROUND(
            (MAX(price) - MIN(price)) /
            NULLIF(MIN(price), 0) * 100, 2
        )                                                     AS day_range_pct
    FROM trades
    GROUP BY ticker, sector, trade_date
)

SELECT
    *,
    CASE
        WHEN avg_price_change_pct > 0.5  THEN 'strong_up'
        WHEN avg_price_change_pct > 0    THEN 'slight_up'
        WHEN avg_price_change_pct < -0.5 THEN 'strong_down'
        WHEN avg_price_change_pct < 0    THEN 'slight_down'
        ELSE 'flat'
    END AS daily_trend
FROM daily
ORDER BY trade_date DESC, total_value_usd DESC
