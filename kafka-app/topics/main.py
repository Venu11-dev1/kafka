"""
main.py
-------
Demo script to create, list, and delete Kafka topics using modular functions.
"""

from list_topic import list_topics
from create_topic import create_topic
from delete_topic import delete_topics_by_name

if __name__ == "__main__":
    print("\n🔧 Kafka AdminClient Demo")

    print("\n📋 Step 1: Listing topics")
    list_topics()

    print("\n🔨 Step 2: Creating demo topics")
    create_topic(["demo-topic-1", "demo-topic-2"], num_partitions=2)

    print("\n📋 Step 3: Listing topics after creation")
    list_topics()

    print("\n🗑️ Step 4: Deleting demo topics")
    delete_topic(["demo-topic-1", "demo-topic-2"])

    print("\n📋 Step 5: Final topic list")
    list_topics()
