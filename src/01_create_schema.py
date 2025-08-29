# src/01_create_schema.py
from sqlalchemy import create_engine, MetaData, Column, Integer, String, Float, DateTime, ForeignKey, Text, Table
from sqlalchemy.engine import URL
from dotenv import load_dotenv, find_dotenv
import os

# ✅ Load config/.env regardless of where you run the script from
load_dotenv(find_dotenv(filename="config/.env", raise_error_if_not_found=True))

def get_engine():
    user = os.getenv("DB_USER", "postgres")
    pwd  = os.getenv("DB_PASSWORD", "")
    host = os.getenv("DB_HOST", "localhost")
    name = os.getenv("DB_NAME", "olist_ecommerce_db")
    port = os.getenv("DB_PORT", "")

    # Only include port if it’s a real number (avoid ':None')
    port_int = None
    if port and str(port).lower() != "none":
        port_int = int(port)

    url = URL.create(
        drivername="postgresql+psycopg2",
        username=user or None,
        password=pwd or None,
        host=host or None,
        port=port_int,          # None -> no ":port" in URL
        database=name or None,
    )
    return create_engine(url, pool_pre_ping=True)

def create_schema():
    engine = get_engine()
    metadata = MetaData()

    # Define tables
    customers = Table('customers', metadata,
        Column('customer_id', String, primary_key=True),
        Column('customer_unique_id', String, nullable=False),
        Column('customer_zip_code_prefix', Integer),
        Column('customer_city', String),
        Column('customer_state', String)
    )

    orders = Table('orders', metadata,
        Column('order_id', String, primary_key=True),
        Column('customer_id', String, ForeignKey('customers.customer_id')),
        Column('order_status', String),
        Column('order_purchase_timestamp', DateTime),
        Column('order_approved_at', DateTime),
        Column('order_delivered_carrier_date', DateTime),
        Column('order_delivered_customer_date', DateTime),
        Column('order_estimated_delivery_date', DateTime)
    )

    order_items = Table('order_items', metadata,
        Column('order_id', String, ForeignKey('orders.order_id'), primary_key=True),
        Column('order_item_id', Integer, primary_key=True),
        Column('product_id', String, nullable=False),
        Column('seller_id', String, nullable=False),
        Column('shipping_limit_date', DateTime),
        Column('price', Float),
        Column('freight_value', Float)
    )

    order_payments = Table('order_payments', metadata,
        Column('order_id', String, ForeignKey('orders.order_id'), primary_key=True),
        Column('payment_sequential', Integer, primary_key=True),
        Column('payment_type', String),
        Column('payment_installments', Integer),
        Column('payment_value', Float)
    )

    order_reviews = Table('order_reviews', metadata,
        Column('review_id', String, primary_key=True),
        Column('order_id', String, ForeignKey('orders.order_id')),
        Column('review_score', Integer),
        Column('review_comment_title', Text),
        Column('review_comment_message', Text),
        Column('review_creation_date', DateTime),
        Column('review_answer_timestamp', DateTime)
    )

    products = Table('products', metadata,
        Column('product_id', String, primary_key=True),
        Column('product_category_name', String),
        Column('product_name_length', Integer),
        Column('product_description_length', Integer),
        Column('product_photos_qty', Integer),
        Column('product_weight_g', Float),
        Column('product_length_cm', Float),
        Column('product_height_cm', Float),
        Column('product_width_cm', Float)
    )

    sellers = Table('sellers', metadata,
        Column('seller_id', String, primary_key=True),
        Column('seller_zip_code_prefix', Integer),
        Column('seller_city', String),
        Column('seller_state', String)
    )

    geolocation = Table('geolocation', metadata,
        Column('geolocation_zip_code_prefix', Integer, primary_key=True),
        Column('geolocation_lat', Float),
        Column('geolocation_lng', Float),
        Column('geolocation_city', String),
        Column('geolocation_state', String)
    )

    translation = Table('category_translation', metadata,
        Column('product_category_name', String, primary_key=True),
        Column('product_category_name_english', String)
    )

    # Staging table for transformed data (fact table)
    fact_sales = Table('fact_sales', metadata,
        Column('sale_id', Integer, primary_key=True, autoincrement=True),
        Column('order_id', String),
        Column('customer_id', String),
        Column('customer_city', String),
        Column('customer_state', String),
        Column('seller_id', String),
        Column('seller_state', String),
        Column('product_id', String),
        Column('product_category', String),
        Column('product_category_english', String),
        Column('price', Float),
        Column('freight_value', Float),
        Column('payment_type', String),
        Column('review_score', Integer),
        Column('order_purchase_date', DateTime),
        Column('delivery_days', Float)  # Computed: delivered - purchased
    )

    # Create all tables
    metadata.create_all(engine)
    print("✅ Olist schema created successfully!")

if __name__ == "__main__":
    create_schema()
