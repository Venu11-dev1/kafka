# producer.py

from confluent_kafka import Producer
from dotenv import load_dotenv
import socket
import os
import mmh3  # pip install mmh3

# Load environment variables from .env file
load_dotenv(override=True)

# Read Kafka broker address from environment
BROKER = os.getenv("KAFKA_BROKER")  # e.g., "localhost:9092"

class KafkaProducer:
    def __init__(self, bootstrap_servers=BROKER):
        """
        Initialize the Kafka producer with required config.
        """
        self.conf = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': socket.gethostname()
        }
        self.producer = Producer(self.conf)

    def delivery_report(self, err, msg):
        """
        Callback to report message delivery result.
        """
        if err is not None:
            print(f"❌ Delivery failed for message: {err}")
        else:
            print(f"✅ Delivered '{msg.value().decode()}' to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")

    def get_partition(self, key, partitions=3):
        """
        Returns partition number based on key hash.
        Ensures same key always maps to same partition.
        """
        return mmh3.hash(key, signed=False) % partitions

    def send(self, topic, messages, use_partitioning=False, partitions=3):
        """
        Send messages to a given topic.
        :param topic: Kafka topic name (str)
        :param messages: str | list[str] | list[dict] (dict with 'key' and 'value')
        :param use_partitioning: whether to print partition assignment using mmh3
        """
        if isinstance(messages, str):
            messages = [messages]

        for msg in messages:
            # Handle dict format: {'key': 'user-1', 'value': 'Hello'}
            if isinstance(msg, dict):
                key = msg.get("key")
                value = msg.get("value")
                encoded_key = key.encode() if key else None
                encoded_value = value.encode()

                if use_partitioning and key:
                    partition = self.get_partition(key, partitions)
                    print(f"🔑 Key: {key} → 🧭 Partition: {partition}")

                self.producer.produce(
                    topic,
                    key=encoded_key,
                    value=encoded_value,
                    callback=self.delivery_report
                )

            else:
                # Just a raw message without key
                self.producer.produce(
                    topic,
                    value=msg.encode(),
                    callback=self.delivery_report
                )

        self.producer.flush()

    def send_to_multiple_topics(self, topic_message_map, use_partitioning=False, partitions=3):
        """
        Send messages to multiple topics.
        :param topic_message_map: dict like {'topic1': ['msg'], 'topic2': [{'key': 'k', 'value': 'v'}]}
        """
        for topic, messages in topic_message_map.items():
            self.send(topic, messages, use_partitioning, partitions)

# Example usage when run directly
if __name__ == "__main__":
    kp = KafkaProducer()

    # # Example 1: Send a single message without key
    # kp.send("demo-topic-1", "✅ Hello from producer.py with .env support")

    # # Example 2: Send multiple messages without key
    # kp.send("demo-topic-1", ["Message 1", "Message 2", "Message 3"])

    # Example 3: Send messages with keys (for partitioned logic)
    keyed_messages = [{"key": f"user-{i % 3}", "value": f"Message {i}"} for i in range(10)]
    kp.send("demo-topic-1", keyed_messages, use_partitioning=True, partitions=3)

    # Example 4: Send to multiple topics with keyed messages
    kp.send_to_multiple_topics({
        "demo-topic-1": [{"key": "sales", "value": "Sales Update"}],
        "marketing-topic": [{"key": "marketing", "value": "Campaign Launch"}, {"value": "No key msg"}]
    }, use_partitioning=True, partitions=3)
