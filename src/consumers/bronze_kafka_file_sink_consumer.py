import json
import os
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaException


KAFKA_TOPICS = [
    "order_events",
    "payment_events",
    "restaurant_events",
    "delivery_status_events",
    "rider_location_events",
    "customer_app_events",
]

CONSUMER_GROUP_ID = "food_delivery_bronze_file_sink_group"

BASE_DIR = Path(__file__).resolve().parents[2]
BRONZE_BASE_DIR = BASE_DIR / "data_lake" / "bronze"


def get_kafka_bootstrap_servers():
    """
    Get Kafka bootstrap servers from environment variable.
    """

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def create_kafka_consumer():
    """
    Create Kafka consumer for Bronze file ingestion.
    """

    consumer_config = {
        "bootstrap.servers": get_kafka_bootstrap_servers(),
        "group.id": CONSUMER_GROUP_ID,
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    }

    consumer = Consumer(consumer_config)
    consumer.subscribe(KAFKA_TOPICS)

    return consumer


def get_current_utc_datetime():
    """
    Return current UTC datetime.
    """

    return datetime.now(timezone.utc)


def get_current_utc_timestamp():
    """
    Return current UTC timestamp string.
    """

    return get_current_utc_datetime().isoformat()


def build_bronze_file_path(topic):
    """
    Build partitioned Bronze file path.

    Example:
        data_lake/bronze/order_events/ingestion_date=2026-05-21/hour=14/events.jsonl
    """

    current_datetime = get_current_utc_datetime()
    ingestion_date = current_datetime.strftime("%Y-%m-%d")
    ingestion_hour = current_datetime.strftime("%H")

    folder_path = (
        BRONZE_BASE_DIR
        / topic
        / f"ingestion_date={ingestion_date}"
        / f"hour={ingestion_hour}"
    )

    folder_path.mkdir(parents=True, exist_ok=True)

    return folder_path / "events.jsonl"


def parse_message_value(message):
    """
    Parse Kafka message value as JSON.

    If parsing fails, return raw text.
    """

    raw_value = message.value().decode("utf-8")

    try:
        return json.loads(raw_value)

    except json.JSONDecodeError:
        return {
            "raw_value": raw_value,
            "parse_error": "Invalid JSON",
        }


def build_bronze_record(message):
    """
    Build Bronze record with Kafka metadata and event payload.
    """

    event_payload = parse_message_value(message)

    message_key = None

    if message.key() is not None:
        message_key = message.key().decode("utf-8")

    return {
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
        "key": message_key,
        "event_payload": event_payload,
        "event_timestamp": event_payload.get("event_timestamp")
        if isinstance(event_payload, dict)
        else None,
        "ingestion_timestamp": get_current_utc_timestamp(),
    }


def write_bronze_record(bronze_record):
    """
    Append one Bronze record to a topic/date/hour JSONL file.
    """

    topic = bronze_record["topic"]
    output_file_path = build_bronze_file_path(topic)

    with output_file_path.open("a", encoding="utf-8") as output_file:
        output_file.write(json.dumps(bronze_record) + "\n")

    return output_file_path


def process_kafka_message(message):
    """
    Convert Kafka message to Bronze record and write to file.
    """

    bronze_record = build_bronze_record(message)
    output_file_path = write_bronze_record(bronze_record)

    print(
        "Wrote Bronze event "
        f"topic={bronze_record['topic']} "
        f"partition={bronze_record['partition']} "
        f"offset={bronze_record['offset']} "
        f"path={output_file_path}"
    )


def run_bronze_kafka_file_sink_consumer():
    """
    Run Bronze Kafka file sink consumer continuously.
    """

    print("Starting Bronze Kafka file sink consumer...")
    print(f"Writing Bronze data to: {BRONZE_BASE_DIR}")

    consumer = create_kafka_consumer()

    try:
        while True:
            message = consumer.poll(timeout=1.0)

            if message is None:
                continue

            if message.error():
                raise KafkaException(message.error())

            process_kafka_message(message)

            consumer.commit(message)

    except KeyboardInterrupt:
        print("Bronze Kafka file sink consumer stopped by user.")

    finally:
        consumer.close()
        print("Kafka consumer closed.")


if __name__ == "__main__":
    run_bronze_kafka_file_sink_consumer()