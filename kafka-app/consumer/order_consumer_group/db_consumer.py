from confluent_kafka import Consumer
from dotenv import load_dotenv
import os, json, psycopg2

# Load environment variables
load_dotenv()

# Kafka config
BROKER = os.getenv("KAFKA_BROKER")
TOPIC = os.getenv("TEST_TOPIC")

# PostgreSQL config
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_DATABASE")
DB_USER = os.getenv("DB_USERNAME")
DB_PASS = os.getenv("DB_PASSWORD")

ENABLE_ORDER_DB_CONSUMER = os.getenv("ENABLE_ORDER_DB_CONSUMER", "true").lower()

if ENABLE_ORDER_DB_CONSUMER == "false":
    print("🚫 Order consumer disabled by config.")
    exit(0)


# Setup PostgreSQL connection
def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASS
    )

def update_order_status(order_id, new_status="processing"):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            "UPDATE orders SET status = %s, updated_at = NOW() WHERE id = %s",
            (new_status, order_id)
        )
        conn.commit()
        cur.close()
        conn.close()
        print(f"✅ DB updated: Order {order_id} -> {new_status}")
    except Exception as e:
        print(f"❌ DB update failed for Order {order_id}: {e}")

def consume_db_updates():
    consumer = Consumer({
        'bootstrap.servers': BROKER,
        'group.id': 'orders-db-group',
        'auto.offset.reset': 'earliest'
    })
    consumer.subscribe([TOPIC])
    print(f"📥 DB Consumer listening on '{TOPIC}'...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            elif msg.error():
                print(f"Kafka error: {msg.error()}")
            else:
                order = json.loads(msg.value().decode('utf-8'))
                update_order_status(order['id'])
    except KeyboardInterrupt:
        print("Stopping DB consumer...")
    finally:
        consumer.close()

if __name__ == "__main__":
    consume_db_updates()
