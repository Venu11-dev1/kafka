# producer_partitioned.py

from confluent_kafka import Producer
import os
from dotenv import load_dotenv
import mmh3  # Used for consistent hashing

# Load environment variables
load_dotenv(override=True)

# Kafka configuration from .env
BROKER = os.getenv("KAFKA_BROKER")
TOPIC_NAME = os.getenv("TOPIC_NAME")

# Initialize Kafka producer
producer = Producer({'bootstrap.servers': BROKER})

# Report delivery success/failure
def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered '{msg.value().decode()}' to {msg.topic()} [Partition: {msg.partition()}]")

# Custom partitioning function using MurmurHash3
def get_partition(key, partitions=3):
    """
    Returns partition number based on key and total partitions.
    Ensures same key always maps to same partition.
    """
    return mmh3.hash(key, signed=False) % partitions

# Simulate producing 10 messages
for i in range(10):
    key = f"user-{i % 3}"  # Keys: user-0, user-1, user-2 repeated
    value = f"Message {i}"
    partition = get_partition(key)

    print(f"🔑 Key: {key} → 🧭 Partition: {partition}")

    # Send message with key (Kafka uses key's hash internally to assign partition)
    producer.produce(
        topic=TOPIC_NAME,
        key=key.encode(),
        value=value.encode(),
        callback=delivery_report
    )

# Wait for all messages to be delivered
producer.flush()
