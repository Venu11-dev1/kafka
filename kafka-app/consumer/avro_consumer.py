"""
Avro Consumer
-------------
Consumes Avro-encoded messages from Kafka and decodes them using the Schema Registry.
"""

import os
import sys
from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
from dotenv import load_dotenv

# Load environment variables from .env
load_dotenv()
BROKER = os.getenv("KAFKA_BROKER")
TOPIC = os.getenv("KAFKA_TOPIC") or "avro-topic"
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")

if not BROKER or not TOPIC:
    print("❌ KAFKA_BROKER or KAFKA_TOPIC not set in .env")
    sys.exit(1)

# Configure Schema Registry Client
schema_registry_conf = {
    'url': SCHEMA_REGISTRY_URL
}
schema_registry_client = SchemaRegistryClient(schema_registry_conf)

# Configure Consumer
consumer_conf = {
    'bootstrap.servers': BROKER,
    'group.id': 'avro-consumer-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True
}
consumer = Consumer(consumer_conf)

# Create AvroDeserializer without a reader schema
avro_deserializer = AvroDeserializer(schema_registry_client)

# Subscribe to topic
consumer.subscribe([TOPIC])


def consume_messages():
    print(f"🚀 Listening to topic '{TOPIC}'...\n")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue

            if msg.error():
                print(f"⚠️ Error: {msg.error()}")
                continue

            try:
                value = avro_deserializer(msg.value(), SerializationContext(TOPIC, MessageField.VALUE))
                print(f"✅ Received message: {value}")
            except Exception as e:
                print(f"❌ Failed to deserialize message: {e}")
    except KeyboardInterrupt:
        print("\n🛑 Stopped by user")
    finally:
        consumer.close()


# Allow standalone execution
if __name__ == "__main__":
    consume_messages()
