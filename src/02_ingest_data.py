# src/02_ingest_data.py
from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Dict, List, Iterable, Tuple

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from tqdm import tqdm
import psycopg2.extras as pg_extras

# --- replace your imports + env load + get_engine with this ---

from sqlalchemy.engine import URL
from dotenv import load_dotenv, find_dotenv
import os

# Load config/.env reliably no matter where you run the script from
load_dotenv(find_dotenv(filename="config/.env", raise_error_if_not_found=True))

def get_engine() -> "Engine":
    user = os.getenv("DB_USER", "postgres")
    pwd  = os.getenv("DB_PASSWORD", "")
    host = os.getenv("DB_HOST", "localhost")
    name = os.getenv("DB_NAME", "olist_ecommerce_db")
    port = os.getenv("DB_PORT", "")

    # Only include the port if it's actually set (avoid ':None')
    port_int = None
    if port and str(port).lower() != "none":
        port_int = int(port)

    url = URL.create(
        drivername="postgresql+psycopg2",
        username=user or None,
        password=pwd or None,
        host=host or None,
        port=port_int,          # None => no ":port" segment
        database=name or None,
    )
    return create_engine(url, pool_pre_ping=True)


def repo_and_csv_dir() -> Tuple[Path, Path]:
    """Determine project root and CSV directory."""
    this_file = Path(__file__).resolve()
    repo_root = this_file.parents[1]  # assumes src/ is directly under project root
    csv_dir = repo_root / "CSVs"
    if not csv_dir.exists():
        raise FileNotFoundError(f"CSVs directory not found at: {csv_dir}")
    return repo_root, csv_dir


# --------------------------------------------------------------------------------------
# Per-file column handling / schema expectations
# --------------------------------------------------------------------------------------
# Explicit timestamp columns per CSV
TIMESTAMPS: Dict[str, List[str]] = {
    "olist_orders_dataset.csv": [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ],
    "olist_order_items_dataset.csv": ["shipping_limit_date"],
    "olist_order_reviews_dataset.csv": ["review_creation_date", "review_answer_timestamp"],
    "olist_customers_dataset.csv": [],
    "olist_order_payments_dataset.csv": [],
    "olist_products_dataset.csv": [],
    "olist_sellers_dataset.csv": [],
    "olist_geolocation_dataset.csv": [],
    "product_category_name_translation.csv": [],
}

# Per-file renames to reconcile CSV headers → schema columns
PER_FILE_RENAME_MAP: Dict[str, Dict[str, str]] = {
    # Kaggle products CSV has typos "lenght"
    "olist_products_dataset.csv": {
        "product_name_lenght": "product_name_length",
        "product_description_lenght": "product_description_length",
    },
}

# CSV filename → destination table
FILE_TO_TABLE = {
    "olist_customers_dataset.csv": "customers",
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "olist_geolocation_dataset.csv": "geolocation",
    "product_category_name_translation.csv": "category_translation",
}

# Primary key columns per table (for dedup and conflict handling)
PRIMARY_KEYS: Dict[str, List[str]] = {
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "geolocation": ["geolocation_zip_code_prefix"],  # CSV has duplicates here
    "category_translation": ["product_category_name"],
}

# Expected dtypes per table (used for coercion)
EXPECTED_DTYPES: Dict[str, Dict[str, str]] = {
    "customers": {
        "customer_id": "string",
        "customer_unique_id": "string",
        "customer_zip_code_prefix": "int",
        "customer_city": "string",
        "customer_state": "string",
    },
    "orders": {
        "order_id": "string",
        "customer_id": "string",
        "order_status": "string",
        "order_purchase_timestamp": "datetime",
        "order_approved_at": "datetime",
        "order_delivered_carrier_date": "datetime",
        "order_delivered_customer_date": "datetime",
        "order_estimated_delivery_date": "datetime",
    },
    "order_items": {
        "order_id": "string",
        "order_item_id": "int",
        "product_id": "string",
        "seller_id": "string",
        "shipping_limit_date": "datetime",
        "price": "float",
        "freight_value": "float",
    },
    "order_payments": {
        "order_id": "string",
        "payment_sequential": "int",
        "payment_type": "string",
        "payment_installments": "int",
        "payment_value": "float",
    },
    "order_reviews": {
        "review_id": "string",
        "order_id": "string",
        "review_score": "int",
        "review_comment_title": "string",
        "review_comment_message": "string",
        "review_creation_date": "datetime",
        "review_answer_timestamp": "datetime",
    },
    "products": {
        "product_id": "string",
        "product_category_name": "string",
        "product_name_length": "int",
        "product_description_length": "int",
        "product_photos_qty": "int",
        "product_weight_g": "float",
        "product_length_cm": "float",
        "product_height_cm": "float",
        "product_width_cm": "float",
    },
    "sellers": {
        "seller_id": "string",
        "seller_zip_code_prefix": "int",
        "seller_city": "string",
        "seller_state": "string",
    },
    "geolocation": {
        "geolocation_zip_code_prefix": "int",
        "geolocation_lat": "float",
        "geolocation_lng": "float",
        "geolocation_city": "string",
        "geolocation_state": "string",
    },
    "category_translation": {
        "product_category_name": "string",
        "product_category_name_english": "string",
    },
}


# --------------------------------------------------------------------------------------
# Coercion / Cleaning helpers
# --------------------------------------------------------------------------------------
def coerce_types(df: pd.DataFrame, table: str) -> pd.DataFrame:
    """Coerce DataFrame columns to expected types."""
    spec = EXPECTED_DTYPES.get(table, {})
    for col, kind in spec.items():
        if col not in df.columns:
            continue
        if kind == "datetime":
            df[col] = pd.to_datetime(df[col], errors="coerce", utc=False)
            if pd.api.types.is_datetime64_any_dtype(df[col]):
                df[col] = df[col].dt.tz_localize(None)
        elif kind == "int":
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
        elif kind == "float":
            df[col] = pd.to_numeric(df[col], errors="coerce").astype(float)
        elif kind == "string":
            df[col] = df[col].astype("string")
    return df


def sanitize_text_columns(df: pd.DataFrame, table: str) -> pd.DataFrame:
    """Remove NUL bytes and trim whitespace from string columns; preserve None."""
    spec = EXPECTED_DTYPES.get(table, {})
    for col, kind in spec.items():
        if col in df.columns and kind == "string":
            def _clean(x):
                if x is None or (isinstance(x, float) and np.isnan(x)):
                    return None
                s = str(x)
                return s.replace("\x00", "").strip() or None
            df[col] = df[col].where(df[col].notna(), None).map(_clean).astype(object)
    return df


def normalize_nulls(df: pd.DataFrame) -> pd.DataFrame:
    """Replace NaN/NaT/<NA> with None to ensure SQL NULL."""
    return df.where(pd.notnull(df), None)


def align_column_order(df: pd.DataFrame, engine: Engine, table: str) -> pd.DataFrame:
    """Align DataFrame columns with DB table schema."""
    insp = inspect(engine)
    cols = [c["name"] for c in insp.get_columns(table)]
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns for table '{table}': {missing}")
    return df[cols]


# --------------------------------------------------------------------------------------
# Fallback insert helpers
# --------------------------------------------------------------------------------------
def _to_python_scalar(v):
    """Cast NumPy/pandas scalars to native Python types for psycopg2."""
    # Nulls
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return None
    # pandas Timestamp -> python datetime
    if isinstance(v, pd.Timestamp):
        return None if pd.isna(v) else v.to_pydatetime()
    # NumPy scalars -> Python scalars
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.floating,)):
        return float(v)
    if isinstance(v, (np.bool_,)):
        return bool(v)
    # Strings: ensure no NUL bytes
    if isinstance(v, str):
        return v.replace("\x00", "")
    return v


def _tuplize(df: pd.DataFrame) -> Iterable[Tuple]:
    """Convert DataFrame rows to tuples with pure-Python scalars."""
    for row in df.itertuples(index=False, name=None):
        yield tuple(_to_python_scalar(v) for v in row)


def _fallback_execute_values(engine: Engine, df: pd.DataFrame, table: str, original_error: Exception | None = None):
    cols = list(df.columns)
    col_sql = ", ".join(f'"{c}"' for c in cols)
    insert_sql = f'INSERT INTO "{table}" ({col_sql}) VALUES %s ON CONFLICT DO NOTHING;'

    conn = None
    cur = None
    try:
        conn = engine.raw_connection()  # DBAPI connection
        cur = conn.cursor()
        pg_extras.execute_values(cur, insert_sql, _tuplize(df), page_size=2000)
        conn.commit()
    except Exception as e2:
        if original_error is not None:
            raise RuntimeError(
                f"to_sql failed with: {original_error!r}\n"
                f"fallback execute_values failed with: {e2!r}"
            )
        raise
    finally:
        try:
            if cur is not None:
                cur.close()
        finally:
            if conn is not None:
                conn.close()


def safe_to_sql(engine: Engine, df: pd.DataFrame, table: str, chunksize: int = 10000):
    """
    Try pandas.to_sql first. If it fails (e.g., UniqueViolation / binding errors),
    fall back to psycopg2.execute_values with ON CONFLICT DO NOTHING.
    For very noisy tables, we can skip pandas path entirely.
    """
    SKIP_PANDAS = {"geolocation"}  # go straight to fallback for these
    if table in SKIP_PANDAS:
        _fallback_execute_values(engine, df, table)
        return

    try:
        df.to_sql(
            table,
            engine,
            if_exists="append",
            index=False,
            method="multi",
            chunksize=chunksize,
        )
    except SQLAlchemyError as e1:
        _fallback_execute_values(engine, df, table, original_error=e1)


# --------------------------------------------------------------------------------------
# Main ingestion unit
# --------------------------------------------------------------------------------------
def ingest_one_csv(engine: Engine, csv_path: Path, table: str) -> int:
    """Load and ingest a single CSV file with full data cleaning."""
    df = pd.read_csv(csv_path, encoding="utf-8")

    # Per-file renames BEFORE any coercion/alignment
    rename_map = PER_FILE_RENAME_MAP.get(csv_path.name, {})
    if rename_map:
        df = df.rename(columns=rename_map)

    # Surgical timestamp parsing
    for col in TIMESTAMPS.get(csv_path.name, []):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce", utc=False)
            if pd.api.types.is_datetime64_any_dtype(df[col]):
                df[col] = df[col].dt.tz_localize(None)

    # Coerce dtypes
    df = coerce_types(df, table)

    # Clean text columns (strip NULs, trim)
    df = sanitize_text_columns(df, table)

    # Normalize NULLs
    df = normalize_nulls(df)

    # Deduplicate on PK (handles CSV-intrinsic dups like geolocation)
    pk = PRIMARY_KEYS.get(table)
    if pk:
        before = len(df)
        df = df.drop_duplicates(subset=pk, keep="first")
        after = len(df)
        if after < before:
            tqdm.write(f"🧹 Deduped {before - after:,} rows for '{table}' on PK {pk}")

    # Align with DB schema (order/selection)
    df = align_column_order(df, engine, table)

    # Final null pass
    df = normalize_nulls(df)

    # Insert with robust fallback
    safe_to_sql(engine, df, table, chunksize=5000 if table == "order_reviews" else 10000)
    return len(df)


# --------------------------------------------------------------------------------------
# Orchestrator
# --------------------------------------------------------------------------------------
def ingest_data():
    """Ingest all Olist CSVs in dependency order to preserve referential integrity."""
    engine = get_engine()
    _, csv_dir = repo_and_csv_dir()

    # Dependency-safe order
    INGESTION_ORDER = [
        # Dimensions
        "olist_customers_dataset.csv",
        "olist_products_dataset.csv",
        "olist_sellers_dataset.csv",
        "olist_geolocation_dataset.csv",
        "product_category_name_translation.csv",
        # Facts
        "olist_orders_dataset.csv",
        # Transactional (depend on orders, and items also on products/sellers)
        "olist_order_items_dataset.csv",
        "olist_order_payments_dataset.csv",
        "olist_order_reviews_dataset.csv",
    ]

    total = len(INGESTION_ORDER)
    print("🚀 Starting data ingestion (dependency-safe order)...\n")

    for file_name in tqdm(INGESTION_ORDER, desc="Ingesting CSVs", total=total):
        table = FILE_TO_TABLE[file_name]
        csv_path = csv_dir / file_name

        if not csv_path.exists():
            tqdm.write(f"❌ Missing file: {csv_path}")
            raise FileNotFoundError(csv_path)

        try:
            start = time.time()
            tqdm.write(f"📊 Loading {file_name} → '{table}'")
            rows = ingest_one_csv(engine, csv_path, table)
            dur = time.time() - start
            tqdm.write(f"✅ Loaded {rows:,} rows into '{table}' in {dur:.2f}s\n")
        except Exception as e:
            tqdm.write(f"❌ Error loading {file_name} → '{table}': {e}")
            raise

    # Optional simple integrity sanity check
    try:
        with engine.connect() as conn:
            orphans = conn.execute(text("""
                SELECT COUNT(*) FROM order_items oi
                WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.order_id = oi.order_id)
            """)).scalar()
            if orphans and int(orphans) > 0:
                tqdm.write(f"⚠️ Found {orphans} orphaned order_items (referential integrity issue)")
            else:
                tqdm.write("✅ Referential integrity check passed: No orphaned records.")
    except Exception as e:
        tqdm.write(f"🔍 Referential check skipped: {e}")

    print("\n🎉 All datasets ingested successfully!")


if __name__ == "__main__":
    ingest_data()
