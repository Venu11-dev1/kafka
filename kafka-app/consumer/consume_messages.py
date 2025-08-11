from confluent_kafka import Consumer
from dotenv import load_dotenv
import os

load_dotenv(override=True)

BROKER = os.getenv("KAFKA_BROKER")
topic_name = os.getenv("TOPIC_NAME")

def consume_messages(topic):
    consumer = Consumer({
        'bootstrap.servers': BROKER,
        'group.id': 'test-group',
        'auto.offset.reset': 'earliest'
    })

    consumer.subscribe([topic]) 

    print(f"📥 Listening for messages on topic: {topic}... (Press Ctrl+C to stop)\n")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue  # No message, just wait again
            elif msg.error():
                print(f"❌ Error: {msg.error()}")
            else:
                key = msg.key().decode('utf-8') if msg.key() else None
                value = msg.value().decode('utf-8')
                partition = msg.partition()
                offset = msg.offset()

                print(f"✅ Received | Key: {key} | Value: {value} | Partition: {partition} | Offset: {offset}")

    except KeyboardInterrupt:
        print("\n🛑 Stopped by user.")

    finally:
        consumer.close()

if __name__ == "__main__":
    print(f"🔍 BROKER: {BROKER}")
    print(f"📌 TOPIC_NAME: {topic_name}")
    consume_messages(topic_name)
