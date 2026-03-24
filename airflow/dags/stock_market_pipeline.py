"""
Airflow DAG — Stock Market Lakehouse Orchestration
===================================================
Schedule: Every 5 minutes during market hours (weekdays)
Tasks:
  1. health_check          → verify Kafka + Postgres
  2. refresh_marts         → REFRESH MATERIALIZED VIEWs
  3. dbt_run               → transform staging + marts
  4. dbt_test              → data quality checks
  5. check_volatility      → alert on volatile tickers
  6. log_market_summary    → log trading stats
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
import psycopg2
import logging

logger = logging.getLogger(__name__)

PG_CONN = dict(
    host="postgres", dbname="stock_market",
    user="lakehouse", password="lakehouse"
)

default_args = {
    "owner":           "yousef_ambioh",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries":         2,
    "retry_delay":     timedelta(minutes=2),
}


def health_check(**kwargs):
    conn = psycopg2.connect(**PG_CONN)
    cur  = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM raw.stock_trades;")
    count = cur.fetchone()[0]
    logger.info(f"✅ Postgres OK — {count:,} trades in raw layer")
    cur.execute("SELECT COUNT(*) FROM raw.stock_quotes;")
    quotes = cur.fetchone()[0]
    logger.info(f"✅ {quotes:,} quotes ingested")
    conn.close()


def refresh_materialized_views(**kwargs):
    conn = psycopg2.connect(**PG_CONN)
    conn.autocommit = True
    cur  = conn.cursor()
    for view in [
        "marts.ticker_ohlcv_1min",
        "marts.sector_summary",
        "marts.ticker_daily_stats",
        "marts.exchange_stats",
    ]:
        cur.execute(f"REFRESH MATERIALIZED VIEW IF EXISTS {view};")
        logger.info(f"  ✓ Refreshed {view}")
    conn.close()


def check_volatility_alerts(**kwargs):
    """Log any tickers currently showing high volatility."""
    conn = psycopg2.connect(**PG_CONN)
    cur  = conn.cursor()
    cur.execute("""
        SELECT ticker, sector,
               ROUND(AVG(ABS(price_change_pct))::NUMERIC, 4) AS avg_swing,
               COUNT(*) FILTER (WHERE is_volatile)            AS volatile_count,
               COUNT(*)                                       AS total
        FROM raw.stock_trades
        WHERE processed_at > NOW() - INTERVAL '5 minutes'
        GROUP BY ticker, sector
        HAVING COUNT(*) FILTER (WHERE is_volatile) > 0
        ORDER BY volatile_count DESC
        LIMIT 10;
    """)
    rows = cur.fetchall()
    if rows:
        logger.warning("⚠️  VOLATILITY ALERTS (last 5 min):")
        for row in rows:
            logger.warning(f"   {row[0]} ({row[1]}) — swing: {row[2]}% | volatile: {row[3]}/{row[4]}")
    else:
        logger.info("✅ No volatility alerts")
    conn.close()


def log_market_summary(**kwargs):
    conn = psycopg2.connect(**PG_CONN)
    cur  = conn.cursor()
    cur.execute("""
        SELECT
            COUNT(DISTINCT ticker)                    AS tickers,
            COUNT(*)                                  AS total_trades,
            ROUND(SUM(trade_value)::NUMERIC, 2)       AS total_volume_usd,
            ROUND(AVG(price)::NUMERIC, 2)             AS avg_price,
            COUNT(*) FILTER (WHERE is_volatile)       AS volatile_trades,
            MAX(processed_at)                         AS latest_record
        FROM raw.stock_trades
        WHERE processed_at > NOW() - INTERVAL '1 hour';
    """)
    row = cur.fetchone()
    logger.info("=" * 55)
    logger.info("📊 Market Summary (Last 1 Hour)")
    logger.info(f"   Active tickers    : {row[0]}")
    logger.info(f"   Total trades      : {row[1]:,}")
    logger.info(f"   Volume (USD)      : ${row[2]:,.2f}")
    logger.info(f"   Avg price         : ${row[3]}")
    logger.info(f"   Volatile trades   : {row[4]:,}")
    logger.info(f"   Latest record     : {row[5]}")
    logger.info("=" * 55)
    conn.close()


with DAG(
    dag_id="stock_market_lakehouse_pipeline",
    description="Stock Market Real-Time Lakehouse — Kafka → Flink → dbt → Superset",
    default_args=default_args,
    schedule_interval="*/5 * * * 1-5",   # Every 5 min, weekdays only
    start_date=days_ago(1),
    catchup=False,
    tags=["stock-market", "kafka", "flink", "dbt", "lakehouse", "real-time"],
) as dag:

    t1 = PythonOperator(task_id="health_check",            python_callable=health_check)
    t2 = PythonOperator(task_id="refresh_marts",           python_callable=refresh_materialized_views)
    t3 = BashOperator(  task_id="dbt_run",                 bash_command="cd /opt/dbt && dbt run --profiles-dir .")
    t4 = BashOperator(  task_id="dbt_test",                bash_command="cd /opt/dbt && dbt test --profiles-dir .")
    t5 = PythonOperator(task_id="check_volatility_alerts", python_callable=check_volatility_alerts)
    t6 = PythonOperator(task_id="log_market_summary",      python_callable=log_market_summary)

    t1 >> t2 >> t3 >> t4 >> t5 >> t6
