# src/05_clear_tables.py
import os
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine
from dotenv import load_dotenv, find_dotenv

# Load env no matter where you run the script from
load_dotenv(find_dotenv("config/.env", raise_error_if_not_found=False))

def get_engine() -> Engine:
    host = os.getenv("DB_HOST", "localhost")
    name = os.getenv("DB_NAME", "olist")
    user = os.getenv("DB_USER", "postgres")
    pwd  = os.getenv("DB_PASSWORD", "")
    port = os.getenv("DB_PORT", "")

    port_int = None
    if port and str(port).lower() != "none":
        port_int = int(port)

    url = URL.create(
        "postgresql+psycopg2",
        username=user or None,
        password=pwd or None,
        host=host or None,
        port=port_int,        # None => no ":port" in URL
        database=name or None,
    )
    return create_engine(url, pool_pre_ping=True)

# Tables from your schema (order doesn't matter with CASCADE)
TABLES = [
    "order_items",
    "order_payments",
    "order_reviews",
    "orders",
    "customers",
    "products",
    "sellers",
    "geolocation",
    "category_translation",
    "fact_sales",
]

def clear_all_tables(confirm: bool = True):
    engine = get_engine()

    table_list_sql = ", ".join(f'"{t}"' for t in TABLES)
    truncate_sql = f"TRUNCATE TABLE {table_list_sql} RESTART IDENTITY CASCADE;"

    if confirm:
        print("⚠️  This will DELETE ALL ROWS and reset sequences in:")
        for t in TABLES: print(f"   • {t}")
        resp = input("Type 'YES' to proceed: ").strip()
        if resp != "YES":
            print("Cancelled."); return

    with engine.begin() as conn:
        # TRUNCATE ... CASCADE handles FKs; no need to fiddle with replication_role
        conn.execute(text(truncate_sql))

    print("✅ All data cleared. Structures kept. Sequences reset.")

if __name__ == "__main__":
    clear_all_tables()
