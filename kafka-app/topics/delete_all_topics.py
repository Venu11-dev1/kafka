from admin_client import admin_client

def delete_all_topics():
    # List all topics
    metadata = admin_client.list_topics(timeout=10)
    topics = list(metadata.topics.keys())

    if not topics:
        print("⚠️  No topics found.")
        return

    print(f"🧹 Deleting topics: {topics}")
    fs = admin_client.delete_topics(topics, operation_timeout=30)

    for topic, f in fs.items():
        try:
            f.result()
            print(f"✅ Deleted topic: {topic}")
        except Exception as e:
            print(f"❌ Failed to delete topic {topic}: {e}")

if __name__ == "__main__":
    delete_all_topics()
