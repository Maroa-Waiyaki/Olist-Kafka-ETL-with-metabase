# src/04_stream_fact_sales_to_kafka.py
from __future__ import annotations

import os, sys, time, json, signal, datetime
from decimal import Decimal
from dotenv import load_dotenv, find_dotenv
from confluent_kafka import Producer
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine

# Load env robustly
load_dotenv(find_dotenv("config/.env", raise_error_if_not_found=True))

def get_engine() -> Engine:
    user = os.getenv("DB_USER", "postgres")
    pwd  = os.getenv("DB_PASSWORD", "")
    host = os.getenv("DB_HOST", "localhost")
    name = os.getenv("DB_NAME", "olist_ecommerce_db")
    port = os.getenv("DB_PORT", "")
    port_int = int(port) if port and str(port).lower() != "none" else None
    return create_engine(URL.create("postgresql+psycopg2", user, pwd, host, port_int, name), pool_pre_ping=True)

def _py(v):
    if v is None: return None
    if isinstance(v, (datetime.datetime, datetime.date)): return v.isoformat()
    if isinstance(v, Decimal): return float(v)
    return v

def row_to_json(row: dict) -> str:
    return json.dumps({k: _py(v) for k, v in row.items()}, ensure_ascii=False)

def main():
    topic = os.getenv("KAFKA_TOPIC", "etl_stream")           # reuse your .env or override
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    poll_sec   = float(os.getenv("POLL_SEC", "1.5"))
    batch_size = int(os.getenv("BATCH_SIZE", "500"))
    last_id    = int(os.getenv("START_FROM_ID", "0"))        # for resume; 0 = from beginning

    p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 50})
    engine = get_engine()

    stopping = False
    def stop(*_):
        nonlocal stopping
        print("\n🛑 Stopping…"); stopping = True
    signal.signal(signal.SIGINT, stop); signal.signal(signal.SIGTERM, stop)

    print(f"🚀 Streaming fact_sales ⇒ Kafka topic '{topic}' (batch={batch_size}, poll={poll_sec}s)")
    while not stopping:
        with engine.begin() as conn:
            rows = conn.execute(text("""
                SELECT *
                FROM fact_sales
                WHERE sale_id > :last_id
                ORDER BY sale_id ASC
                LIMIT :lim
            """), {"last_id": last_id, "lim": batch_size}).mappings().all()

        if not rows:
            p.poll(0); time.sleep(poll_sec); continue

        for r in rows:
            rec = dict(r)
            key = str(rec["sale_id"])
            p.produce(topic, key=key, value=row_to_json(rec),
                      on_delivery=lambda err, msg: print(f"❌ {err}") if err else None)
            last_id = max(last_id, rec["sale_id"])
            p.poll(0)
        p.flush()

    p.flush()
    print("✅ Producer done.")

if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"❌ Producer fatal: {e}"); sys.exit(1)
