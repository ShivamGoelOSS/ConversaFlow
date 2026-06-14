"""
api/kafka_producer.py

A singleton Kafka producer used by the API service to publish messages.

Why singleton?
  Creating a Kafka producer is expensive (network connection + auth).
  We create it once at startup and reuse it for every request.
"""

import json
import os
import logging

from confluent_kafka import Producer

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Module-level singleton
_producer: Producer | None = None


def get_producer() -> Producer:
    """Return the singleton Kafka producer, creating it if needed."""
    global _producer
    if _producer is None:
        _producer = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            # Retry on transient errors
            "retries": 3,
            "retry.backoff.ms": 500,
        })
        logger.info("Kafka producer initialized (brokers: %s)", KAFKA_BOOTSTRAP_SERVERS)
    return _producer


def delivery_report(err, msg):
    """
    Callback invoked by Kafka when a message is acknowledged (or fails).
    Kafka calls this asynchronously — it's our confirmation that the message
    was actually written to the broker.
    """
    if err is not None:
        logger.error("Kafka delivery failed for topic=%s: %s", msg.topic(), err)
    else:
        logger.debug(
            "Message delivered → topic=%s partition=%d offset=%d",
            msg.topic(), msg.partition(), msg.offset()
        )


def publish(topic: str, message: dict) -> None:
    """
    Serialize `message` as JSON and publish it to `topic`.

    Args:
        topic:   Kafka topic name (e.g. "audio_jobs")
        message: A dict that will be JSON-serialized as the message value
    """
    producer = get_producer()
    payload = json.dumps(message).encode("utf-8")

    producer.produce(
        topic=topic,
        value=payload,
        callback=delivery_report,
    )

    # poll(0) triggers delivery callbacks for already-completed sends
    # without blocking — keeps the internal queue flushed
    producer.poll(0)
    logger.info("Published to topic=%s payload=%s", topic, message)
