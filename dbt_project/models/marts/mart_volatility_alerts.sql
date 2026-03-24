-- models/marts/mart_volatility_alerts.sql
-- Real-time volatile ticker detection — useful for alert dashboard

WITH trades AS (
    SELECT * FROM {{ ref('stg_trades') }}
),

recent AS (
    SELECT
        ticker,
        sector,
        trade_date,
        trade_hour,
        COUNT(*) FILTER (WHERE is_volatile)                     AS volatile_count,
        COUNT(*)                                                AS total_count,
        ROUND(
            COUNT(*) FILTER (WHERE is_volatile)::NUMERIC /
            NULLIF(COUNT(*), 0) * 100, 1
        )                                                       AS volatility_rate,
        ROUND(MAX(ABS(price_change_pct))::NUMERIC, 4)           AS max_swing,
        ROUND(AVG(price_std)::NUMERIC, 4)                       AS avg_std,
        ROUND(AVG(price)::NUMERIC, 2)                           AS avg_price,
        ROUND(SUM(trade_value)::NUMERIC, 2)                     AS hour_volume_usd
    FROM trades
    GROUP BY ticker, sector, trade_date, trade_hour
)

SELECT
    *,
    CASE
        WHEN volatility_rate > 20 THEN '🔴 HIGH ALERT'
        WHEN volatility_rate > 10 THEN '🟡 ELEVATED'
        ELSE '🟢 NORMAL'
    END AS alert_level
FROM recent
WHERE volatile_count > 0
ORDER BY trade_date DESC, trade_hour DESC, volatility_rate DESC
