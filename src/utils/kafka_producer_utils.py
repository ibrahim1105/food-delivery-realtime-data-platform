import json
import os
from datetime import datetime, timezone

from confluent_kafka import Producer


def get_kafka_bootstrap_servers():
    """
    Get Kafka bootstrap server from environment variable.

    When running locally from Mac:
        localhost:9092

    When running inside Docker later:
        kafka:29092
    """

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def create_kafka_producer():
    """
    Create Kafka producer instance.
    """

    producer_config = {
        "bootstrap.servers": get_kafka_bootstrap_servers(),
        "client.id": "food-delivery-event-producer",
    }

    return Producer(producer_config)


def get_current_utc_timestamp():
    """
    Return current UTC timestamp in ISO format.
    """

    return datetime.now(timezone.utc).isoformat()


def delivery_report(error, message):
    """
    Callback function called by Kafka after message delivery.
    """

    if error is not None:
        print(f"Message delivery failed: {error}")
    else:
        print(
            f"Message delivered to topic={message.topic()} "
            f"partition={message.partition()} offset={message.offset()}"
        )


def send_event(producer, topic, key, event):
    """
    Send one JSON event to Kafka.
    """

    producer.produce(
        topic=topic,
        key=str(key),
        value=json.dumps(event),
        callback=delivery_report,
    )

    producer.poll(0)


def flush_producer(producer):
    """
    Wait until all queued Kafka messages are delivered.
    """

    producer.flush()