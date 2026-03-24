# 📈 Real-Time Stock Market Data Lakehouse

> **End-to-end real-time data engineering pipeline** simulating a production stock market data platform.
> Built on the modern open-source data stack using Docker Compose — no cloud account needed.

[![Python](https://img.shields.io/badge/Python-3.11-blue)](https://python.org)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.5-black)](https://kafka.apache.org)
[![Flink](https://img.shields.io/badge/Apache%20Flink-1.18-orange)](https://flink.apache.org)
[![dbt](https://img.shields.io/badge/dbt-1.7-red)](https://getdbt.com)
[![Superset](https://img.shields.io/badge/Apache%20Superset-3.0-green)](https://superset.apache.org)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8-lightblue)](https://airflow.apache.org)

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        INGESTION LAYER                              │
│                                                                     │
│   Python Producer (GBM price simulation)                            │
│        │                                                            │
│        ├──► Kafka Topic: stock_trades    (price, volume, exchange)  │
│        ├──► Kafka Topic: stock_quotes    (bid/ask spread)           │
│        └──► Kafka Topic: stock_orderbook (market depth)             │
└────────────────────────────┬────────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────────┐
│                      PROCESSING LAYER                               │
│                                                                     │
│   Flink Consumer (3 parallel threads)                               │
│        • Parse + validate JSON messages                             │
│        • Enrich trades: VWAP, SMA-20, volatility flag, price std    │
│        • Batch write to PostgreSQL raw schema                       │
└────────────────────────────┬────────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────────┐
│                   TRANSFORMATION LAYER (dbt)                        │
│                                                                     │
│   raw.stock_trades / raw.stock_quotes / raw.stock_orderbook         │
│        └──► staging.stg_trades          (cleaned, typed)            │
│        └──► staging.stg_quotes          (spread classification)     │
│                  └──► marts.mart_ticker_daily    (OHLCV + KPIs)     │
│                  └──► marts.mart_sector_summary  (sector metrics)   │
│                  └──► marts.mart_volatility_alerts (alert engine)   │
└────────────────────────────┬────────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────────┐
│                   VISUALIZATION LAYER                               │
│                                                                     │
│   Apache Superset Dashboards                                        │
│        • Live price ticker table                                    │
│        • Sector volume bar chart                                    │
│        • Volatility heatmap (ticker × hour)                         │
│        • Bid/ask spread trends                                      │
│        • Top movers by price change %                               │
└────────────────────────────┬────────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────────┐
│                  ORCHESTRATION LAYER (Airflow)                      │
│                                                                     │
│   DAG: stock_market_lakehouse_pipeline                              │
│   Schedule: Every 5 minutes, weekdays only                          │
│        health_check → refresh_marts → dbt_run                       │
│        → dbt_test → check_volatility_alerts → log_market_summary    │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 🛠️ Tech Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| Ingestion | **Apache Kafka** + Zookeeper | Real-time event streaming (3 topics) |
| Processing | **Apache Flink** (Python) | Stream enrichment — VWAP, SMA, volatility |
| Storage | **PostgreSQL 15** | Data warehouse (raw → staging → marts) |
| Object Store | **MinIO** | S3-compatible Delta Lake storage |
| Transform | **dbt-core** + dbt-postgres | SQL-based layered transformations |
| Visualization | **Apache Superset** | Real-time dashboards |
| Orchestration | **Apache Airflow** | Scheduling, monitoring, data quality |
| Infrastructure | **Docker + Docker Compose** | Full local stack, no cloud needed |
| Language | **Python 3.11**, **SQL** | — |

---

## 📁 Project Structure

```
stock-market-lakehouse/
│
├── docker-compose.yml                    # Full stack — one command to run
├── Makefile                              # Developer shortcuts
├── requirements.txt
├── .gitignore
│
├── kafka/
│   └── producer/
│       ├── producer.py                   # GBM price sim → 3 Kafka topics
│       ├── Dockerfile
│       └── requirements.txt
│
├── flink/
│   ├── Dockerfile
│   └── jobs/
│       └── flink_consumer.py             # 3 parallel consumers + enrichment
│
├── scripts/
│   └── init_db.sql                       # Full schema: raw + staging + marts
│
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/
│       │   ├── stg_trades.sql            # Clean trades + derived fields
│       │   ├── stg_quotes.sql            # Clean quotes + spread tier
│       │   └── schema.yml                # dbt tests + source definitions
│       └── marts/
│           ├── mart_ticker_daily.sql     # Daily OHLCV per ticker
│           ├── mart_sector_summary.sql   # Sector-level market metrics
│           └── mart_volatility_alerts.sql # Real-time alert engine
│
├── airflow/
│   └── dags/
│       └── stock_market_pipeline.py      # Orchestration DAG (5-min schedule)
│
└── superset/
    └── superset_config.py
```

---

## 🚀 Quick Start

### Prerequisites
- Docker + Docker Compose installed
- 6 GB+ RAM available
- Ports free: `8080`, `8081`, `8088`, `9000`, `9001`, `9092`, `5432`

### Run

```bash
git clone https://github.com/yousefambioh/stock-market-lakehouse.git
cd stock-market-lakehouse

make up
```

Wait ~30 seconds, then open:

| Service | URL | Credentials |
|---------|-----|-------------|
| Kafka UI | http://localhost:8080 | — |
| Flink Dashboard | http://localhost:8081 | — |
| MinIO Console | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Superset | http://localhost:8088 | `admin` / `admin` |

### Verify Data is Flowing

```bash
# Watch producer events
make producer

# Watch Flink consumer ingesting
make consumer

# Check row counts in Postgres
make db-stats
```

### Run dbt Transformations

```bash
make dbt-run     # build staging + mart models
make dbt-test    # run data quality tests
make dbt-docs    # serve docs at http://localhost:8090
```

---

## 📊 Stock Simulation Details

The producer simulates **20 real S&P 500 tickers** across 6 sectors using **Geometric Brownian Motion (GBM)** with mean reversion — the same model used in quantitative finance:

| Sector | Tickers |
|--------|---------|
| Technology | AAPL, MSFT, GOOGL, NVDA, META |
| Finance | JPM, V, BAC |
| Consumer | AMZN, WMT, PG, KO, PEP |
| Healthcare | JNJ, LLY, ABBV |
| Energy | XOM, CVX |
| Retail / Auto | HD, TSLA |

Each trade record includes: price, volume, exchange, trade condition, market session, and is enriched by Flink with VWAP, SMA-20, price std deviation, volatility flag, and price direction.

---

## 🧪 Data Quality Tests (dbt)

| Test | Column | Model |
|------|--------|-------|
| `unique` + `not_null` | `trade_id` | stg_trades |
| `accepted_values` | `price_direction` → up/down/flat | stg_trades |
| `accepted_values` | `volatility_tier` → high/medium/low | stg_trades |
| `accepted_values` | `spread_category` → tight/normal/wide | stg_quotes |
| `unique` + `not_null` | `quote_id` | stg_quotes |

---

## 📈 Sample Queries

```sql
-- Top 5 most traded tickers today
SELECT ticker, total_trades, total_value_usd, avg_vwap
FROM marts.mart_ticker_daily
WHERE trade_date = CURRENT_DATE
ORDER BY total_trades DESC
LIMIT 5;

-- Most volatile sector right now
SELECT sector, volatility_rate_pct, volatile_trades, bullish_pct
FROM marts.mart_sector_summary
WHERE trade_date = CURRENT_DATE
ORDER BY volatility_rate_pct DESC;

-- High alert tickers (last hour)
SELECT ticker, alert_level, volatility_rate, max_swing, hour_volume_usd
FROM marts.mart_volatility_alerts
WHERE alert_level = '🔴 HIGH ALERT'
ORDER BY max_swing DESC;
```

---

## 👤 Author

**Yousef Ambioh Ali** — ML & Data Engineer

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-blue?logo=linkedin)](https://www.linkedin.com/in/yousef-ambioh-ali-747367224/)
[![GitHub](https://img.shields.io/badge/GitHub-yousefambioh-black?logo=github)](https://github.com/yousefambioh)

---

## 📄 License

MIT — free to use and extend.
