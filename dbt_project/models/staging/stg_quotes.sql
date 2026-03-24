-- models/staging/stg_quotes.sql
-- Clean bid/ask quotes for spread analysis

WITH source AS (
    SELECT * FROM {{ source('raw', 'stock_quotes') }}
)

SELECT
    quote_id,
    ticker,
    sector,
    bid_price::NUMERIC(12,2)    AS bid_price,
    ask_price::NUMERIC(12,2)    AS ask_price,
    bid_size,
    ask_size,
    spread::NUMERIC(8,4)        AS spread,
    spread_bps::NUMERIC(8,2)    AS spread_bps,
    mid_price::NUMERIC(12,2)    AS mid_price,
    exchange,
    CASE
        WHEN spread_bps < 5    THEN 'tight'
        WHEN spread_bps < 15   THEN 'normal'
        ELSE 'wide'
    END                         AS spread_category,
    bid_size::FLOAT / NULLIF(ask_size, 0) AS bid_ask_ratio,
    event_timestamp,
    DATE(event_timestamp AT TIME ZONE 'UTC') AS quote_date
FROM source
WHERE
    bid_price > 0
    AND ask_price > bid_price
    AND quote_id IS NOT NULL
