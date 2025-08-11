"""
JSON Producer
-------------
Reads a Python dictionary or list of dictionaries, serializes to JSON, and produces to Kafka.
"""

import json
import os
import sys
from confluent_kafka import Producer
from dotenv import load_dotenv

# Load environment variables
load_dotenv()
BROKER = os.getenv("KAFKA_BROKER")
TOPIC = os.getenv("JSON_KAFKA_TOPIC")

if not BROKER or not TOPIC:
    print("❌ KAFKA_BROKER or JSON_KAFKA_TOPIC not set in .env")
    sys.exit(1)

# Configure Kafka Producer
producer = Producer({'bootstrap.servers': BROKER})

# Delivery callback for error handling
def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed for record: {err}")
    else:
        print(f"✅ Message delivered to {msg.topic()} [{msg.partition()}]")

def produce_json(data):
    """
    Produces single or multiple JSON messages.
    - data: dict or list of dicts
    """
    try:
        # If data is a single dict, wrap it in a list
        if isinstance(data, dict):
            data = [data]

        for obj in data:
            json_value = json.dumps(obj)
            producer.produce(TOPIC, value=json_value.encode("utf-8"), callback=delivery_report)

        producer.flush()
    except Exception as e:
        print(f"❌ Error during production: {e}")

# Example usage:

if __name__ == "__main__":
    # Single dict example
    single_user = {
        "id": 1,
        "name": "Venu",
        "email": "venu@example.com"
    }

    # Multiple dicts example
    multiple_users = [
        {"id": 2, "name": "Alice", "email": "alice@example.com"},
        {"id": 3, "name": "Bob", "email": "bob@example.com"}
    ]

    print("🚀 Sending single user:")
    produce_json(single_user)

    print("\n🚀 Sending multiple users:")
    produce_json(multiple_users)
