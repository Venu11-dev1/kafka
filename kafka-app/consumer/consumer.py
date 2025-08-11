# Import the Consumer class from the confluent_kafka package
from confluent_kafka import Consumer
from dotenv import load_dotenv
import os

# ✅ Use full path inside container
load_dotenv(override=True)

BROKER = os.getenv("KAFKA_BROKER")
topic_name = os.getenv("TOPIC_NAME")

# Define a function to consume messages from a specific Kafka topic
def consume_messages(topic):
    # Create a Kafka Consumer instance with configuration:
    # - 'bootstrap.servers': address of the Kafka broker
    # - 'group.id': consumer group this consumer belongs to (helps manage message offset tracking)
    # - 'auto.offset.reset': tells the consumer what to do when there is no initial offset
    #    'earliest' = read from the beginning of the topic
    consumer = Consumer({
        'bootstrap.servers': BROKER,
        'group.id': 'test-group',
        'auto.offset.reset': 'earliest'
    })

    # Subscribe to the specified topic (can also subscribe to multiple topics)
    consumer.subscribe([topic])

    print(f"📥 Listening for messages on topic: {topic}...")

    # Poll for new messages from the topic
    # timeout=5.0 means it will wait up to 5 seconds for a message
    msg = consumer.poll(timeout=5.0)

    # If no message was received
    if msg is None:
        print("⚠️  No message received.")
    # If there's an error with the message
    elif msg.error():
        print(f"❌ Error: {msg.error()}")
    else:
        # If message is successfully received, decode and print it
        print(f"✅ Received: {msg.value().decode('utf-8')}")

    # Close the consumer to free resources and commit offsets
    consumer.close()

# ✅ Run if script is executed directly
if __name__ == "__main__":
    print(f"🔍 BROKER: {BROKER}")
    print(f"📌 TOPIC_NAME: {topic_name}")
    consume_messages(topic_name)