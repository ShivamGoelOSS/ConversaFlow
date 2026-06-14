"""
scripts/init_topics.py

Creates the required Kafka topics if they don't already exist.

Run this script if you want explicit topic control (otherwise Kafka
auto-creates topics when the first message is published).

Usage:
    docker compose exec kafka python /scripts/init_topics.py
  OR:
    python scripts/init_topics.py  (with KAFKA_BOOTSTRAP_SERVERS set)
"""

import os
import sys
from confluent_kafka.admin import AdminClient, NewTopic

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Topic definitions: (name, num_partitions, replication_factor)
# For local dev, replication_factor=1 (only 1 broker)
TOPICS = [
    NewTopic("audio_jobs",       num_partitions=3, replication_factor=1),
    NewTopic("transcript_jobs",  num_partitions=3, replication_factor=1),
    NewTopic("analysis_jobs",    num_partitions=3, replication_factor=1),
]


def main():
    print(f"Connecting to Kafka at: {KAFKA_BOOTSTRAP}")
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})

    # Check existing topics
    existing = admin.list_topics(timeout=10).topics.keys()
    print(f"Existing topics: {list(existing)}")

    # Filter out already-existing topics
    new_topics = [t for t in TOPICS if t.topic not in existing]

    if not new_topics:
        print("All topics already exist — nothing to do.")
        return

    print(f"Creating topics: {[t.topic for t in new_topics]}")
    futures = admin.create_topics(new_topics)

    for topic, future in futures.items():
        try:
            future.result()
            print(f"  ✓ Created: {topic}")
        except Exception as e:
            print(f"  ✗ Failed to create {topic}: {e}", file=sys.stderr)

    # Verify
    print("\nAll topics:")
    for t in admin.list_topics(timeout=10).topics.keys():
        print(f"  • {t}")


if __name__ == "__main__":
    main()
