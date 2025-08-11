from confluent_kafka import Consumer
from dotenv import load_dotenv
import os
import json
import smtplib
from email.mime.text import MIMEText
import psycopg2


# Load environment variables
load_dotenv()

# Kafka config
BROKER = os.getenv("KAFKA_BROKER")
TOPIC = os.getenv("TEST_TOPIC")

# SMTP config
SMTP_HOST = os.getenv("SMTP_HOST")
SMTP_PORT = int(os.getenv("SMTP_PORT", 587))
SMTP_USER = os.getenv("SMTP_USER")
SMTP_PASS = os.getenv("SMTP_PASS")
MAIL_FROM = os.getenv("MAIL_FROM")

# PostgreSQL config
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_DATABASE")
DB_USER = os.getenv("DB_USERNAME")
DB_PASS = os.getenv("DB_PASSWORD")

ENABLE_ORDER_CONSUMER = os.getenv("ENABLE_ORDER_CONSUMER", "true").lower()

if ENABLE_ORDER_CONSUMER == "false":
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

# Send confirmation email
def send_email(to_email, order_number):
    try:
        msg = MIMEText(f"Your order {order_number} has been received and is being processed.")
        msg["Subject"] = f"Order Confirmation - {order_number}"
        msg["From"] = MAIL_FROM
        msg["To"] = to_email

        server = smtplib.SMTP(SMTP_HOST, SMTP_PORT)
        server.starttls()
        server.login(SMTP_USER, SMTP_PASS)
        server.sendmail(MAIL_FROM, [to_email], msg.as_string())
        server.quit()

        print(f"📧 Email sent to {to_email} for order {order_number}")
    except Exception as e:
        print(f"❌ Email failed: {e}")

# Update order status in DB
def update_order_status(order_id, new_status="processing"):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("UPDATE orders SET status = %s, updated_at = NOW() WHERE id = %s", (new_status, order_id))       
        conn.commit()
        cur.close()
        conn.close()
        print(f"✅ DB updated: Order {order_id} status -> {new_status}")
    except Exception as e:
        print(f"❌ DB update failed for Order {order_id}: {e}")

# Consume messages from Kafka
def consume_orders():
    consumer = Consumer({
        'bootstrap.servers': BROKER,
        'group.id': 'orders-consumer-group',
        'auto.offset.reset': 'earliest'
    })

    consumer.subscribe([TOPIC])
    print(f"📥 Listening for orders on topic '{TOPIC}'...\n")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue
            elif msg.error():
                print(f"❌ Kafka error: {msg.error()}")
            else:
                order = json.loads(msg.value().decode('utf-8'))
                print(f"📦 Processing Order #{order['order_number']} for {order['email']}")

                send_email(order['email'], order['order_number'])
                update_order_status(order['id'])

    except KeyboardInterrupt:
        print("\n🛑 Stopped by user.")

    finally:
        consumer.close()

if __name__ == "__main__":
    consume_orders()
