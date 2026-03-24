-- models/marts/mart_sector_summary.sql
-- Sector-level aggregations for market overview dashboard

WITH trades AS (
    SELECT * FROM {{ ref('stg_trades') }}
)

SELECT
    sector,
    trade_date,
    COUNT(DISTINCT ticker)                                   AS tickers_active,
    COUNT(*)                                                 AS total_trades,
    ROUND(SUM(trade_value)::NUMERIC, 2)                      AS total_volume_usd,
    ROUND(AVG(price)::NUMERIC, 2)                            AS avg_price,
    ROUND(AVG(price_change_pct)::NUMERIC, 4)                 AS avg_price_change_pct,
    ROUND(AVG(price_std)::NUMERIC, 4)                        AS avg_volatility,
    COUNT(*) FILTER (WHERE is_volatile)                      AS volatile_trades,
    ROUND(
        COUNT(*) FILTER (WHERE is_volatile)::NUMERIC /
        NULLIF(COUNT(*), 0) * 100, 2
    )                                                        AS volatility_rate_pct,
    COUNT(*) FILTER (WHERE price_direction = 'up')           AS up_ticks,
    COUNT(*) FILTER (WHERE price_direction = 'down')         AS down_ticks,
    ROUND(
        COUNT(*) FILTER (WHERE price_direction = 'up')::NUMERIC /
        NULLIF(COUNT(*), 0) * 100, 1
    )                                                        AS bullish_pct
FROM trades
GROUP BY sector, trade_date
ORDER BY trade_date DESC, total_volume_usd DESC
