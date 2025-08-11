"""
Avro Producer
-------------
Reads Python dicts, serializes them with Avro schema via Schema Registry,
and produces Avro-encoded messages to Kafka.
"""

import os
import sys
from confluent_kafka import SerializingProducer
from confluent_kafka.serialization import StringSerializer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from dotenv import load_dotenv
import json

# Load environment variables
load_dotenv()

BROKER = os.getenv("KAFKA_BROKER")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL")
TOPIC = os.getenv("AVRO_KAFKA_TOPIC")

if not BROKER or not SCHEMA_REGISTRY_URL or not TOPIC:
    print("❌ Missing environment variables (KAFKA_BROKER, SCHEMA_REGISTRY_URL, AVRO_KAFKA_TOPIC)")
    sys.exit(1)

# Load Avro schema string
with open("../schemas/user.avsc") as f:
    schema_str = f.read()

# Function to convert Python dict to record (identity here)
def user_to_dict(obj, ctx):
    # We assume obj is a dict matching schema fields
    return obj

# Initialize Schema Registry client
schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
schema_registry_client = SchemaRegistryClient(schema_registry_conf)

# Initialize Avro Serializer
avro_serializer = AvroSerializer(schema_registry_client, schema_str, user_to_dict)

# Configure Producer with Avro serializer
producer_conf = {
    'bootstrap.servers': BROKER,
    'key.serializer': StringSerializer('utf_8'),
    'value.serializer': avro_serializer
}

producer = SerializingProducer(producer_conf)

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Message delivery failed: {err}")
    else:
        print(f"✅ Message delivered to {msg.topic()} [{msg.partition()}] offset {msg.offset()}")

if __name__ == "__main__":
    # Example user records to send
    users = [
        {"id": 1, "name": "Venu", "email": "venu@example.com"},
        {"id": 2, "name": "Alice", "email": "alice@example.com"},
        {"id": 3, "name": "Bob", "email": "bob@example.com"}
    ]

    for user in users:
        producer.produce(topic=TOPIC, key=str(user["id"]), value=user, on_delivery=delivery_report)
        producer.flush()
