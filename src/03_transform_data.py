# src/03_transform_data.py
from __future__ import annotations

import os
import sys
import logging
from contextlib import contextmanager
from typing import Dict, Iterable, Any, List

from dotenv import load_dotenv, find_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, URL
from sqlalchemy.exc import (
    SQLAlchemyError,
    OperationalError,
    IntegrityError,
    ProgrammingError,
    DatabaseError,
)

# ---------------------------
# Logging setup
# ---------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
)
log = logging.getLogger("transform")

# ---------------------------
# Config / Engine
# ---------------------------
# ✅ Load config/.env reliably no matter where you run from
load_dotenv(find_dotenv(filename="config/.env", raise_error_if_not_found=True))

REQUIRED_ENV = ["DB_USER", "DB_PASSWORD", "DB_HOST", "DB_PORT", "DB_NAME"]

SOURCE_TABLES = [
    "customers",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "products",
    "sellers",
    "geolocation",
    "category_translation",
]
TARGET_TABLE = "fact_sales"

def require_env() -> None:
    missing = [k for k in REQUIRED_ENV if not os.getenv(k)]
    if missing:
        raise EnvironmentError(f"Missing required env vars: {missing}")

def get_engine() -> Engine:
    """Create SQLAlchemy engine using psycopg2 driver; omit port if unset."""
    user = os.getenv("DB_USER", "postgres")
    pwd  = os.getenv("DB_PASSWORD", "")
    host = os.getenv("DB_HOST", "localhost")
    name = os.getenv("DB_NAME", "olist_ecommerce_db")
    port = os.getenv("DB_PORT", "")

    port_int = None
    if port and str(port).lower() != "none":
        port_int = int(port)

    url = URL.create(
        drivername="postgresql+psycopg2",
        username=user or None,
        password=pwd or None,
        host=host or None,
        port=port_int,      # None => no ":port" segment
        database=name or None,
    )
    return create_engine(url, pool_pre_ping=True)

# ---------------------------
# Transform SQL
# ---------------------------
# Transform SQL (same logic as before; payments/reviews collapsed sensibly)
TRANSFORM_SQL = text("""
WITH payments_cte AS (
  SELECT DISTINCT ON (op.order_id)
         op.order_id,
         op.payment_type
  FROM order_payments op
  ORDER BY op.order_id, op.payment_value DESC, op.payment_sequential DESC
),
reviews_cte AS (
  SELECT DISTINCT ON (r.order_id)
         r.order_id,
         r.review_score
  FROM order_reviews r
  ORDER BY r.order_id, r.review_creation_date DESC
)
INSERT INTO fact_sales (
    order_id,
    customer_id,
    customer_city,
    customer_state,
    seller_id,
    seller_state,
    product_id,
    product_category,
    product_category_english,
    price,
    freight_value,
    payment_type,
    review_score,
    order_purchase_date,
    delivery_days
)
SELECT
    oi.order_id,
    o.customer_id,
    c.customer_city,
    c.customer_state,
    oi.seller_id,
    s.seller_state,
    oi.product_id,
    p.product_category_name AS product_category,
    t.product_category_name_english AS product_category_english,
    oi.price,
    oi.freight_value,
    pay.payment_type,
    COALESCE(rv.review_score, 0) AS review_score,
    o.order_purchase_timestamp AS order_purchase_date,
    CASE
      WHEN o.order_delivered_customer_date IS NULL THEN NULL
      ELSE EXTRACT(EPOCH FROM (o.order_delivered_customer_date - o.order_purchase_timestamp)) / 86400.0
    END AS delivery_days
FROM order_items oi
JOIN orders o               ON oi.order_id = o.order_id
JOIN customers c            ON o.customer_id = c.customer_id
JOIN sellers s              ON oi.seller_id = s.seller_id
JOIN products p             ON oi.product_id = p.product_id
LEFT JOIN category_translation t
                             ON p.product_category_name = t.product_category_name
LEFT JOIN payments_cte pay   ON o.order_id = pay.order_id
LEFT JOIN reviews_cte  rv    ON o.order_id = rv.order_id
WHERE o.order_status = 'delivered';
""")

DAILY_METRICS_SQL = text("""
SELECT
  DATE(order_purchase_date) AS date,
  COUNT(DISTINCT order_id)  AS total_orders,
  SUM(price)                AS total_revenue,
  AVG(NULLIF(review_score, 0)) AS avg_review_score,
  AVG(delivery_days)        AS avg_delivery_days
FROM fact_sales
GROUP BY 1
ORDER BY 1;
""")

# ---------------------------
# Utilities
# ---------------------------
@contextmanager
def step(msg: str):
    log.info("▶ %s", msg)
    try:
        yield
        log.info("✔ %s — done", msg)
    except Exception:
        log.exception("✖ %s — failed", msg)
        raise

def _table_exists(conn, table: str) -> bool:
    sql = text("""
        SELECT EXISTS (
          SELECT 1 FROM information_schema.tables
          WHERE table_schema = 'public' AND table_name = :t
        )
    """)
    return bool(conn.execute(sql, {"t": table}).scalar())

def _rowcount(conn, table: str) -> int:
    return int(conn.execute(text(f'SELECT COUNT(*) FROM "{table}"')).scalar() or 0)

def _validate_sources(conn) -> Dict[str, int]:
    """Ensure source tables exist and have rows; return counts."""
    counts: Dict[str, int] = {}
    for t in SOURCE_TABLES:
        if not _table_exists(conn, t):
            raise RuntimeError(f"Required source table '{t}' does not exist.")
        cnt = _rowcount(conn, t)
        counts[t] = cnt
        if t in {"customers", "orders", "order_items"} and cnt == 0:
            raise RuntimeError(f"Critical source table '{t}' is empty (0 rows).")
    return counts

def _ensure_indexes(conn):
    """Create helpful indexes to speed up Metabase queries."""
    idx_sql = [
        f'CREATE INDEX IF NOT EXISTS ix_{TARGET_TABLE}_order_purchase_date ON "{TARGET_TABLE}"(order_purchase_date)',
        f'CREATE INDEX IF NOT EXISTS ix_{TARGET_TABLE}_order_id ON "{TARGET_TABLE}"(order_id)',
        f'CREATE INDEX IF NOT EXISTS ix_{TARGET_TABLE}_customer_id ON "{TARGET_TABLE}"(customer_id)',
        f'CREATE INDEX IF NOT EXISTS ix_{TARGET_TABLE}_seller_id ON "{TARGET_TABLE}"(seller_id)',
        f'CREATE INDEX IF NOT EXISTS ix_{TARGET_TABLE}_product_id ON "{TARGET_TABLE}"(product_id)',
        f'CREATE INDEX IF NOT EXISTS ix_{TARGET_TABLE}_product_category ON "{TARGET_TABLE}"(product_category)',
    ]
    for sql in idx_sql:
        conn.execute(text(sql))

# ---------------------------
# Main
# ---------------------------
def transform_and_enhance(statement_timeout_ms: int = 600000) -> List[Dict[str, Any]]:
    """
    Rebuilds the staging table 'fact_sales' from base tables with safety checks.
    Returns daily metrics rows (list of dicts) for quick QA.
    """
    require_env()
    engine = get_engine()

    try:
        with engine.begin() as conn:
            # 1) Set a statement timeout (protect long/accidental queries)
            with step(f"Setting statement_timeout to {statement_timeout_ms} ms"):
                conn.execute(text(f"SET LOCAL statement_timeout = {statement_timeout_ms};"))

            # 2) Validate source tables exist + have data
            with step("Validating source tables and counts"):
                counts = _validate_sources(conn)
                log.info("Source counts: %s", counts)

            # 3) Ensure target table exists
            with step(f"Ensuring target table '{TARGET_TABLE}' exists"):
                if not _table_exists(conn, TARGET_TABLE):
                    raise RuntimeError(
                        f"Target table '{TARGET_TABLE}' does not exist. "
                        f"Run your schema creator first (01_create_schema.py)."
                    )

            # 4) Truncate target and load data in the same transaction
            with step(f"Refreshing '{TARGET_TABLE}' (TRUNCATE + INSERT)"):
                conn.execute(text(f'TRUNCATE TABLE "{TARGET_TABLE}" RESTART IDENTITY;'))
                conn.execute(TRANSFORM_SQL)

            # 4b) Ensure indexes for Metabase speed
            with step("Ensuring indexes for Metabase speed"):
                _ensure_indexes(conn)

            # 5) Post-load validation
            with step("Validating target rowcount and nulls in key fields"):
                target_rows = _rowcount(conn, TARGET_TABLE)
                if target_rows == 0:
                    raise RuntimeError(f"Transform produced 0 rows in '{TARGET_TABLE}'.")
                # Sample null checks (Metabase friendliness)
                null_checks = {
                    "order_id": "order_id IS NULL",
                    "customer_id": "customer_id IS NULL",
                    "product_id": "product_id IS NULL",
                }
                for field, predicate in null_checks.items():
                    n = conn.execute(
                        text(f'SELECT COUNT(*) FROM "{TARGET_TABLE}" WHERE {predicate}')
                    ).scalar()
                    if n and int(n) > 0:
                        log.warning("Field '%s' has %s NULL rows in %s", field, int(n), TARGET_TABLE)

                log.info("Inserted rows in %s: %s", TARGET_TABLE, target_rows)

            # 6) Return daily metrics
            with step("Computing daily metrics"):
                rows = conn.execute(DAILY_METRICS_SQL).mappings().all()
                daily_metrics = [dict(r) for r in rows]
                log.info("Daily metrics rows: %s", len(daily_metrics))

        log.info("✅ Transformation completed successfully.")
        return daily_metrics

    except IntegrityError as e:
        log.error("Integrity error during transform (PK/FK/Unique). Details:\n%s", e)
        raise
    except ProgrammingError as e:
        log.error("SQL programming error (syntax/columns). Details:\n%s", e)
        raise
    except OperationalError as e:
        log.error("Operational DB error (connection/timeout). Details:\n%s", e)
        raise
    except DatabaseError as e:
        log.error("General database error. Details:\n%s", e)
        raise
    except SQLAlchemyError as e:
        log.error("SQLAlchemy error. Details:\n%s", e)
        raise
    except EnvironmentError as e:
        log.error("Configuration error: %s", e)
        raise
    except Exception as e:
        log.exception("Unexpected error during transform: %s", e)
        raise

if __name__ == "__main__":
    try:
        metrics = transform_and_enhance()
        # Optional: light CLI output
        if metrics:
            preview = metrics[:5]
            log.info("Daily metrics preview (first 5 rows): %s", preview)
    except Exception:
        # Non-zero exit for CI/CD visibility
        sys.exit(1)
