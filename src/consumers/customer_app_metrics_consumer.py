import json
import os
from datetime import datetime

from confluent_kafka import Consumer, KafkaException
from sqlalchemy import text

from src.utils.postgres_connection import create_postgres_engine


KAFKA_TOPICS = [
    "customer_app_events",
]

CONSUMER_GROUP_ID = "food_delivery_customer_app_metrics_group"


EVENT_TYPE_TO_METRIC_NAME = {
    "app_open": "app_open_count",
    "restaurant_view": "restaurant_view_count",
    "menu_item_view": "menu_item_view_count",
    "add_to_cart": "add_to_cart_count",
    "checkout_started": "checkout_started_count",
    "order_placed": "order_placed_count",
    "cart_abandon": "cart_abandon_count",
}


def get_kafka_bootstrap_servers():
    """
    Get Kafka bootstrap servers from environment variable.
    """

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def create_kafka_consumer():
    """
    Create Kafka consumer.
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

    If parsing fails, use current timestamp.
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
    Increment one customer app metric.
    """

    connection.execute(
        text(
            """
            INSERT INTO analytics.customer_app_event_metrics (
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
                metric_value = analytics.customer_app_event_metrics.metric_value + :increment_value,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "metric_name": metric_name,
            "increment_value": increment_value,
        },
    )


def get_metric_value(connection, metric_name):
    """
    Read one metric value.
    """

    result = connection.execute(
        text(
            """
            SELECT metric_value
            FROM analytics.customer_app_event_metrics
            WHERE metric_name = :metric_name;
            """
        ),
        {
            "metric_name": metric_name,
        },
    ).scalar()

    if result is None:
        return 0

    return float(result)


def upsert_funnel_metric(connection, metric_name, metric_value):
    """
    Insert or update one funnel metric.
    """

    connection.execute(
        text(
            """
            INSERT INTO analytics.customer_funnel_metrics (
                metric_name,
                metric_value,
                updated_at
            )
            VALUES (
                :metric_name,
                :metric_value,
                CURRENT_TIMESTAMP
            )
            ON CONFLICT (metric_name)
            DO UPDATE SET
                metric_value = EXCLUDED.metric_value,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "metric_name": metric_name,
            "metric_value": round(metric_value, 2),
        },
    )


def safe_percentage(numerator, denominator):
    """
    Calculate percentage safely.
    """

    if denominator == 0:
        return 0

    return (numerator / denominator) * 100


def recalculate_funnel_metrics(connection):
    """
    Recalculate customer funnel conversion rates.
    """

    restaurant_view_count = get_metric_value(
        connection,
        "restaurant_view_count",
    )
    add_to_cart_count = get_metric_value(
        connection,
        "add_to_cart_count",
    )
    checkout_started_count = get_metric_value(
        connection,
        "checkout_started_count",
    )
    order_placed_count = get_metric_value(
        connection,
        "order_placed_count",
    )
    cart_abandon_count = get_metric_value(
        connection,
        "cart_abandon_count",
    )

    view_to_cart_rate = safe_percentage(
        add_to_cart_count,
        restaurant_view_count,
    )
    cart_to_checkout_rate = safe_percentage(
        checkout_started_count,
        add_to_cart_count,
    )
    checkout_to_order_rate = safe_percentage(
        order_placed_count,
        checkout_started_count,
    )
    cart_abandon_rate = safe_percentage(
        cart_abandon_count,
        add_to_cart_count,
    )

    upsert_funnel_metric(
        connection,
        "view_to_cart_rate",
        view_to_cart_rate,
    )
    upsert_funnel_metric(
        connection,
        "cart_to_checkout_rate",
        cart_to_checkout_rate,
    )
    upsert_funnel_metric(
        connection,
        "checkout_to_order_rate",
        checkout_to_order_rate,
    )
    upsert_funnel_metric(
        connection,
        "cart_abandon_rate",
        cart_abandon_rate,
    )


def update_session_state(connection, event):
    """
    Insert or update latest state of a customer app session.
    """

    event_timestamp = parse_event_timestamp(event)

    connection.execute(
        text(
            """
            INSERT INTO analytics.customer_app_session_state (
                session_id,
                customer_id,
                restaurant_id,
                menu_item_id,
                latest_event_type,
                first_event_at,
                latest_event_at,
                event_count,
                updated_at
            )
            VALUES (
                :session_id,
                :customer_id,
                :restaurant_id,
                :menu_item_id,
                :latest_event_type,
                :event_timestamp,
                :event_timestamp,
                1,
                CURRENT_TIMESTAMP
            )
            ON CONFLICT (session_id)
            DO UPDATE SET
                customer_id = COALESCE(EXCLUDED.customer_id, analytics.customer_app_session_state.customer_id),
                restaurant_id = COALESCE(EXCLUDED.restaurant_id, analytics.customer_app_session_state.restaurant_id),
                menu_item_id = COALESCE(EXCLUDED.menu_item_id, analytics.customer_app_session_state.menu_item_id),
                latest_event_type = EXCLUDED.latest_event_type,
                latest_event_at = EXCLUDED.latest_event_at,
                event_count = analytics.customer_app_session_state.event_count + 1,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "session_id": event["session_id"],
            "customer_id": event.get("customer_id"),
            "restaurant_id": event.get("restaurant_id"),
            "menu_item_id": event.get("menu_item_id"),
            "latest_event_type": event.get("event_type"),
            "event_timestamp": event_timestamp,
        },
    )


def process_customer_app_event(connection, event):
    """
    Process one customer app event.
    """

    session_id = event.get("session_id")
    event_type = event.get("event_type")

    if session_id is None:
        print("Skipping customer app event because session_id is missing.")
        return

    if event_type not in EVENT_TYPE_TO_METRIC_NAME:
        print(f"Skipping unknown customer app event_type={event_type}")
        return

    update_session_state(connection, event)

    metric_name = EVENT_TYPE_TO_METRIC_NAME[event_type]
    increment_metric(connection, metric_name, 1)

    recalculate_funnel_metrics(connection)


def process_kafka_message(engine, message):
    """
    Process one Kafka message.
    """

    event = json.loads(message.value().decode("utf-8"))

    print(
        f"Processing customer_app_event "
        f"session_id={event.get('session_id')} "
        f"event_type={event.get('event_type')}"
    )

    with engine.begin() as connection:
        process_customer_app_event(connection, event)


def run_customer_app_metrics_consumer():
    """
    Run customer app metrics consumer continuously.
    """

    print("Starting customer app metrics consumer...")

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
        print("Customer app metrics consumer stopped by user.")

    finally:
        consumer.close()
        print("Kafka consumer closed.")


if __name__ == "__main__":
    run_customer_app_metrics_consumer()