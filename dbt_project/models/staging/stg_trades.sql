-- models/staging/stg_trades.sql
-- Cleans, types, and enriches raw trades from Flink consumer

WITH source AS (
    SELECT * FROM {{ source('raw', 'stock_trades') }}
),

enriched AS (
    SELECT
        trade_id,
        ticker,
        sector,
        price::NUMERIC(12,2)                                        AS price,
        volume,
        trade_value::NUMERIC(18,2)                                  AS trade_value,
        exchange,
        UPPER(trade_condition)                                      AS trade_condition,
        is_uptick,
        market_session,
        vwap::NUMERIC(12,2)                                         AS vwap,
        sma_20::NUMERIC(12,2)                                       AS sma_20,
        price_std::NUMERIC(10,4)                                    AS price_std,
        is_volatile,
        ROUND(price_change_pct::NUMERIC, 4)                         AS price_change_pct,

        -- Derived fields
        CASE
            WHEN price_change_pct > 0  THEN 'up'
            WHEN price_change_pct < 0  THEN 'down'
            ELSE 'flat'
        END                                                         AS price_direction,

        ROUND((price - vwap) / NULLIF(vwap, 0) * 100, 4)           AS price_vs_vwap_pct,

        CASE
            WHEN ABS(price_change_pct) > 1.0  THEN 'high'
            WHEN ABS(price_change_pct) > 0.3  THEN 'medium'
            ELSE 'low'
        END                                                         AS volatility_tier,

        event_timestamp,
        DATE(event_timestamp AT TIME ZONE 'UTC')                    AS trade_date,
        EXTRACT(HOUR FROM event_timestamp AT TIME ZONE 'UTC')::INT  AS trade_hour,
        processed_at

    FROM source
    WHERE
        price > 0
        AND volume > 0
        AND trade_id IS NOT NULL
        AND event_timestamp IS NOT NULL
)

SELECT * FROM enriched
