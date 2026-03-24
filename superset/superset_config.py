import os

SECRET_KEY = os.getenv("SUPERSET_SECRET_KEY", "stock_lakehouse_secret_key_2024")

SQLALCHEMY_DATABASE_URI = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg2://lakehouse:lakehouse@postgres:5432/stock_market"
)

FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "DASHBOARD_NATIVE_FILTERS":   True,
    "DASHBOARD_CROSS_FILTERS":    True,
}

CACHE_CONFIG = {
    "CACHE_TYPE":            "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 60,   # short TTL for real-time feel
}

WTF_CSRF_ENABLED      = False
SESSION_COOKIE_SAMESITE = None
SESSION_COOKIE_SECURE   = False
