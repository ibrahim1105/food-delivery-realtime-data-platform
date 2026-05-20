import json
import os
from datetime import datetime

from confluent_kafka import Consumer, KafkaException
from sqlalchemy import text

from src.utils.postgres_connection import create_postgres_engine


KAFKA_TOPICS = [
    "rider_location_events",
    "delivery_status_events",
]

CONSUMER_GROUP_ID = "food_delivery_rider_metrics_group"


DELIVERY_STATUS_TO_METRIC = {
    "rider_assigned": "rider_assigned_count",
    "picked_up": "rider_picked_up_count",
    "on_the_way": "rider_on_the_way_count",
    "delivered": "rider_delivered_count",
    "delivery_failed": "rider_delivery_failed_count",
}


DELIVERY_STATUS_TO_SUMMARY_COLUMN = {
    "rider_assigned": "assigned_count",
    "picked_up": "picked_up_count",
    "on_the_way": "on_the_way_count",
    "delivered": "delivered_count",
    "delivery_failed": "delivery_failed_count",
}


def get_kafka_bootstrap_servers():
    """
    Get Kafka bootstrap servers from environment variable.
    """

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def create_kafka_consumer():
    """
    Create Kafka consumer for rider-related topics.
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


def parse_event_timestamp(event):
    """
    Convert event_timestamp string to Python datetime.
    """

    try:
        event_timestamp = event.get("event_timestamp")

        if event_timestamp is None:
            return datetime.utcnow()

        return datetime.fromisoformat(
            event_timestamp.replace("Z", "+00:00")
        ).replace(tzinfo=None)

    except Exception:
        return datetime.utcnow()


def increment_metric(connection, metric_name, increment_value=1):
    """
    Increment one global rider metric.
    """

    connection.execute(
        text(
            """
            INSERT INTO analytics.rider_metrics (
                metric_name,
                metric_value,
                updated_at
            )
            VALUES (
                :metric_name,
                :increment_value,
                CURRENT_TIMESTAMP
            )
            ON CONFLICT (metric_name)
            DO UPDATE SET
                metric_value = analytics.rider_metrics.metric_value + :increment_value,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "metric_name": metric_name,
            "increment_value": increment_value,
        },
    )


def recalculate_unique_riders_seen(connection):
    """
    Recalculate the number of unique riders seen in rider_realtime_state.
    """

    unique_rider_count = connection.execute(
        text(
            """
            SELECT COUNT(DISTINCT rider_id)
            FROM analytics.rider_realtime_state;
            """
        )
    ).scalar()

    connection.execute(
        text(
            """
            INSERT INTO analytics.rider_metrics (
                metric_name,
                metric_value,
                updated_at
            )
            VALUES (
                'unique_riders_seen',
                :unique_rider_count,
                CURRENT_TIMESTAMP
            )
            ON CONFLICT (metric_name)
            DO UPDATE SET
                metric_value = EXCLUDED.metric_value,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "unique_rider_count": unique_rider_count,
        },
    )


def process_rider_location_event(connection, event):
    """
    Process rider location update.
    """

    rider_id = event.get("rider_id")

    if rider_id is None:
        print("Skipping rider location event because rider_id is missing.")
        return

    event_timestamp = parse_event_timestamp(event)

    connection.execute(
        text(
            """
            INSERT INTO analytics.rider_realtime_state (
                rider_id,
                current_order_id,
                latest_latitude,
                latest_longitude,
                latest_speed_kmph,
                last_location_at,
                updated_at
            )
            VALUES (
                :rider_id,
                :current_order_id,
                :latest_latitude,
                :latest_longitude,
                :latest_speed_kmph,
                :last_location_at,
                CURRENT_TIMESTAMP
            )
            ON CONFLICT (rider_id)
            DO UPDATE SET
                current_order_id = COALESCE(EXCLUDED.current_order_id, analytics.rider_realtime_state.current_order_id),
                latest_latitude = EXCLUDED.latest_latitude,
                latest_longitude = EXCLUDED.latest_longitude,
                latest_speed_kmph = EXCLUDED.latest_speed_kmph,
                last_location_at = EXCLUDED.last_location_at,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "rider_id": rider_id,
            "current_order_id": event.get("order_id"),
            "latest_latitude": event.get("latitude"),
            "latest_longitude": event.get("longitude"),
            "latest_speed_kmph": event.get("speed_kmph"),
            "last_location_at": event_timestamp,
        },
    )

    increment_metric(connection, "rider_location_update_count", 1)
    recalculate_unique_riders_seen(connection)


def update_rider_delivery_summary(connection, rider_id, delivery_status):
    """
    Increment rider-level delivery summary count.
    """

    summary_column = DELIVERY_STATUS_TO_SUMMARY_COLUMN.get(delivery_status)

    if summary_column is None:
        return

    sql = f"""
        INSERT INTO analytics.rider_delivery_summary (
            rider_id,
            {summary_column},
            updated_at
        )
        VALUES (
            :rider_id,
            1,
            CURRENT_TIMESTAMP
        )
        ON CONFLICT (rider_id)
        DO UPDATE SET
            {summary_column} = analytics.rider_delivery_summary.{summary_column} + 1,
            updated_at = CURRENT_TIMESTAMP;
    """

    connection.execute(
        text(sql),
        {
            "rider_id": rider_id,
        },
    )


def process_delivery_status_event(connection, event):
    """
    Process rider-related delivery status event.
    """

    rider_id = event.get("rider_id")
    delivery_status = event.get("delivery_status")

    if rider_id is None:
        print("Skipping delivery status event because rider_id is missing.")
        return

    if delivery_status not in DELIVERY_STATUS_TO_METRIC:
        print(f"Skipping unknown delivery_status={delivery_status}")
        return

    event_timestamp = parse_event_timestamp(event)

    connection.execute(
        text(
            """
            INSERT INTO analytics.rider_realtime_state (
                rider_id,
                current_order_id,
                latest_delivery_status,
                last_delivery_event_at,
                updated_at
            )
            VALUES (
                :rider_id,
                :current_order_id,
                :latest_delivery_status,
                :last_delivery_event_at,
                CURRENT_TIMESTAMP
            )
            ON CONFLICT (rider_id)
            DO UPDATE SET
                current_order_id = COALESCE(EXCLUDED.current_order_id, analytics.rider_realtime_state.current_order_id),
                latest_delivery_status = EXCLUDED.latest_delivery_status,
                last_delivery_event_at = EXCLUDED.last_delivery_event_at,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "rider_id": rider_id,
            "current_order_id": event.get("order_id"),
            "latest_delivery_status": delivery_status,
            "last_delivery_event_at": event_timestamp,
        },
    )

    metric_name = DELIVERY_STATUS_TO_METRIC[delivery_status]
    increment_metric(connection, metric_name, 1)

    update_rider_delivery_summary(
        connection=connection,
        rider_id=rider_id,
        delivery_status=delivery_status,
    )

    recalculate_unique_riders_seen(connection)


def process_kafka_message(engine, message):
    """
    Process one Kafka message.
    """

    topic = message.topic()
    event = json.loads(message.value().decode("utf-8"))

    print(
        f"Processing rider event topic={topic}, "
        f"rider_id={event.get('rider_id')}, "
        f"order_id={event.get('order_id')}"
    )

    with engine.begin() as connection:
        if topic == "rider_location_events":
            process_rider_location_event(connection, event)

        elif topic == "delivery_status_events":
            process_delivery_status_event(connection, event)


def run_rider_metrics_consumer():
    """
    Run rider metrics consumer continuously.
    """

    print("Starting rider metrics consumer...")

    consumer = create_kafka_consumer()
    engine = create_postgres_engine()

    try:
        while True:
            message = consumer.poll(timeout=1.0)

            if message is None:
                continue

            if message.error():
                raise KafkaException(message.error())

            process_kafka_message(engine, message)

            consumer.commit(message)

    except KeyboardInterrupt:
        print("Rider metrics consumer stopped by user.")

    finally:
        consumer.close()
        print("Kafka consumer closed.")


if __name__ == "__main__":
    run_rider_metrics_consumer()