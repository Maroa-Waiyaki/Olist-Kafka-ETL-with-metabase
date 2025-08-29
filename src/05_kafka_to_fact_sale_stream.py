# src/05_kafka_to_fact_sale_stream.py
from __future__ import annotations
import os, sys, json
from datetime import datetime
from dotenv import load_dotenv, find_dotenv
from confluent_kafka import Consumer
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

load_dotenv(find_dotenv("config/.env", raise_error_if_not_found=True))

SINK_TABLE = "fact_sale_stream"   # 👈 as requested

def get_engine():
    user = os.getenv("DB_USER", "postgres")
    pwd  = os.getenv("DB_PASSWORD", "")
    host = os.getenv("DB_HOST", "localhost")
    name = os.getenv("DB_NAME", "olist_ecommerce_db")
    port = os.getenv("DB_PORT", "")
    port_int = int(port) if port and str(port).lower() != "none" else None
    return create_engine(URL.create("postgresql+psycopg2", user, pwd, host, port_int, name), pool_pre_ping=True)

DDL = f"""
CREATE TABLE IF NOT EXISTS {SINK_TABLE} (LIKE fact_sales INCLUDING ALL);
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'pk_{SINK_TABLE}_sale_id'
    ) THEN
        ALTER TABLE {SINK_TABLE} ADD CONSTRAINT pk_{SINK_TABLE}_sale_id PRIMARY KEY (sale_id);
    END IF;
END$$;

-- helpful indexes for Metabase speed (idempotent)
CREATE INDEX IF NOT EXISTS ix_{SINK_TABLE}_order_purchase_date ON {SINK_TABLE}(order_purchase_date);
CREATE INDEX IF NOT EXISTS ix_{SINK_TABLE}_order_id ON {SINK_TABLE}(order_id);
CREATE INDEX IF NOT EXISTS ix_{SINK_TABLE}_customer_id ON {SINK_TABLE}(customer_id);
CREATE INDEX IF NOT EXISTS ix_{SINK_TABLE}_seller_id ON {SINK_TABLE}(seller_id);
CREATE INDEX IF NOT EXISTS ix_{SINK_TABLE}_product_id ON {SINK_TABLE}(product_id);
CREATE INDEX IF NOT EXISTS ix_{SINK_TABLE}_product_category ON {SINK_TABLE}(product_category);
"""

UPSERT = f"""
INSERT INTO {SINK_TABLE} (
  sale_id, order_id, customer_id, customer_city, customer_state, seller_id, seller_state,
  product_id, product_category, product_category_english, price, freight_value, payment_type,
  review_score, order_purchase_date, delivery_days
) VALUES (
  :sale_id, :order_id, :customer_id, :customer_city, :customer_state, :seller_id, :seller_state,
  :product_id, :product_category, :product_category_english, :price, :freight_value, :payment_type,
  :review_score, :order_purchase_date, :delivery_days
)
ON CONFLICT (sale_id) DO UPDATE SET
  order_id = EXCLUDED.order_id,
  customer_id = EXCLUDED.customer_id,
  customer_city = EXCLUDED.customer_city,
  customer_state = EXCLUDED.customer_state,
  seller_id = EXCLUDED.seller_id,
  seller_state = EXCLUDED.seller_state,
  product_id = EXCLUDED.product_id,
  product_category = EXCLUDED.product_category,
  product_category_english = EXCLUDED.product_category_english,
  price = EXCLUDED.price,
  freight_value = EXCLUDED.freight_value,
  payment_type = EXCLUDED.payment_type,
  review_score = EXCLUDED.review_score,
  order_purchase_date = EXCLUDED.order_purchase_date,
  delivery_days = EXCLUDED.delivery_days;
"""

def normalize(payload: dict) -> dict:
    # Convert ISO strings to datetime for SQLAlchemy
    if payload.get("order_purchase_date"):
        payload["order_purchase_date"] = datetime.fromisoformat(str(payload["order_purchase_date"]))
    return payload

def main():
    topic = os.getenv("KAFKA_TOPIC", "etl_stream")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    group_id = os.getenv("KAFKA_GROUP_ID", "olist_fact_sale_stream")

    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    c.subscribe([topic])

    eng = get_engine()
    with eng.begin() as conn:
        conn.execute(text(DDL))

    print(f"📥 Consuming '{topic}' → upserting into {SINK_TABLE}")
    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"❌ Kafka error: {msg.error()}"); continue

            data = json.loads(msg.value().decode("utf-8"))
            data = normalize(data)

            with eng.begin() as conn:
                conn.execute(text(UPSERT), data)
    except KeyboardInterrupt:
        pass
    finally:
        c.close()
        print("👋 Consumer closed.")

if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"❌ Consumer fatal: {e}"); sys.exit(1)
