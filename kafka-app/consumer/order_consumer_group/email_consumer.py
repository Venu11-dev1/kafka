from confluent_kafka import Consumer
from dotenv import load_dotenv
import os, json, smtplib
from email.mime.text import MIMEText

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

ENABLE_ORDER_EMAIL_CONSUMER = os.getenv("ENABLE_ORDER_EMAIL_CONSUMER", "true").lower()

if ENABLE_ORDER_EMAIL_CONSUMER == "false":
    print("🚫 Order consumer disabled by config.")
    exit(0)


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

def consume_emails():
    consumer = Consumer({
        'bootstrap.servers': BROKER,
        'group.id': 'orders-email-group',
        'auto.offset.reset': 'earliest'
    })
    consumer.subscribe([TOPIC])
    print(f"📥 Email Consumer listening on '{TOPIC}'...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            elif msg.error():
                print(f"Kafka error: {msg.error()}")
            else:
                order = json.loads(msg.value().decode('utf-8'))
                send_email(order['email'], order['order_number'])
    except KeyboardInterrupt:
        print("Stopping email consumer...")
    finally:
        consumer.close()

if __name__ == "__main__":
    consume_emails()
