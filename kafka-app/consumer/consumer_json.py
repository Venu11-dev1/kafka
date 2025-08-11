"""
JSON Consumer
-------------
Consumes Kafka messages, deserializes JSON strings back into Python dicts.
"""

import json
import os
import sys
from confluent_kafka import Consumer
from dotenv import load_dotenv

# Load env vars
load_dotenv()
BROKER = os.getenv("KAFKA_BROKER")
TOPIC = os.getenv("JSON_KAFKA_TOPIC")

if not BROKER or not TOPIC:
    print("❌ KAFKA_BROKER or JSON_KAFKA_TOPIC not set in .env")
    sys.exit(1)

# Configure Kafka Consumer
consumer = Consumer({
    'bootstrap.servers': BROKER,
    'group.id': 'json-consumer-group',
    'auto.offset.reset': 'earliest'
})

consumer.subscribe([TOPIC])

# Consume loop
print(f"🔄 Waiting for messages on topic '{TOPIC}'...")
try:
    while True:
        msg = consumer.poll(1.0)  # timeout in seconds

        if msg is None:
            continue
        if msg.error():
            print(f"❌ Error: {msg.error()}")
            continue

        try:
            value = msg.value().decode("utf-8")
            data = json.loads(value)
            print(f"📥 Received: {data}")
        except json.JSONDecodeError as e:
            print(f"❌ JSON decode error: {e}")

except KeyboardInterrupt:
    print("🛑 Stopped by user")

finally:
    consumer.close()

# Allow standalone run
if __name__ == "__main__":
    pass
