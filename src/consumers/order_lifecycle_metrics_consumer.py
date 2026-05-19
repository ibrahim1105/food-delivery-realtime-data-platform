import json
import os
from datetime import datetime

from confluent_kafka import Consumer, KafkaException
from sqlalchemy import text

from src.utils.postgres_connection import create_postgres_engine


KAFKA_TOPICS = [
    "order_events",
    "payment_events",
    "restaurant_events",
    "delivery_status_events",
]

CONSUMER_GROUP_ID = "food_delivery_order_lifecycle_metrics_group"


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
        "auto.offset.reset": "earliest",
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
    Increment one metric in analytics.live_order_metrics.
    """

    connection.execute(
        text(
            """
            INSERT INTO analytics.live_order_metrics (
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
                metric_value = analytics.live_order_metrics.metric_value + :increment_value,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "metric_name": metric_name,
            "increment_value": increment_value,
        },
    )


def insert_alert(connection, alert_type, severity, order_id, alert_message):
    """
    Insert one alert into monitoring.realtime_alerts.
    """

    connection.execute(
        text(
            """
            INSERT INTO monitoring.realtime_alerts (
                alert_type,
                severity,
                order_id,
                alert_message
            )
            VALUES (
                :alert_type,
                :severity,
                :order_id,
                :alert_message
            );
            """
        ),
        {
            "alert_type": alert_type,
            "severity": severity,
            "order_id": order_id,
            "alert_message": alert_message,
        },
    )


def process_order_event(connection, event):
    """
    Process order_created event.
    """

    event_timestamp = parse_event_timestamp(event)

    connection.execute(
        text(
            """
            INSERT INTO analytics.order_lifecycle_state (
                order_id,
                customer_id,
                restaurant_id,
                order_total,
                payment_method,
                created_at,
                updated_at
            )
            VALUES (
                :order_id,
                :customer_id,
                :restaurant_id,
                :order_total,
                :payment_method,
                :created_at,
                CURRENT_TIMESTAMP
            )
            ON CONFLICT (order_id)
            DO UPDATE SET
                customer_id = EXCLUDED.customer_id,
                restaurant_id = EXCLUDED.restaurant_id,
                order_total = EXCLUDED.order_total,
                payment_method = EXCLUDED.payment_method,
                created_at = EXCLUDED.created_at,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "order_id": event["order_id"],
            "customer_id": event.get("customer_id"),
            "restaurant_id": event.get("restaurant_id"),
            "order_total": event.get("order_total", 0),
            "payment_method": event.get("payment_method"),
            "created_at": event_timestamp,
        },
    )

    increment_metric(connection, "total_orders_created", 1)
    increment_metric(connection, "total_revenue_created", event.get("order_total", 0))


def process_payment_event(connection, event):
    """
    Process payment event.
    """

    event_timestamp = parse_event_timestamp(event)
    payment_status = event.get("payment_status")
    order_id = event.get("order_id")

    connection.execute(
        text(
            """
            INSERT INTO analytics.order_lifecycle_state (
                order_id,
                customer_id,
                payment_method,
                payment_status,
                payment_at,
                updated_at
            )
            VALUES (
                :order_id,
                :customer_id,
                :payment_method,
                :payment_status,
                :payment_at,
                CURRENT_TIMESTAMP
            )
            ON CONFLICT (order_id)
            DO UPDATE SET
                customer_id = COALESCE(EXCLUDED.customer_id, analytics.order_lifecycle_state.customer_id),
                payment_method = COALESCE(EXCLUDED.payment_method, analytics.order_lifecycle_state.payment_method),
                payment_status = EXCLUDED.payment_status,
                payment_at = EXCLUDED.payment_at,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "order_id": order_id,
            "customer_id": event.get("customer_id"),
            "payment_method": event.get("payment_method"),
            "payment_status": payment_status,
            "payment_at": event_timestamp,
        },
    )

    if payment_status == "success":
        increment_metric(connection, "payment_success_count", 1)

    elif payment_status == "failed":
        increment_metric(connection, "payment_failed_count", 1)

        insert_alert(
            connection=connection,
            alert_type="PAYMENT_FAILED",
            severity="MEDIUM",
            order_id=order_id,
            alert_message=f"Payment failed for order {order_id}. Reason: {event.get('failure_reason')}",
        )


def process_restaurant_event(connection, event):
    """
    Process restaurant accepted/rejected event.
    """

    event_timestamp = parse_event_timestamp(event)
    restaurant_decision = event.get("restaurant_decision")
    order_id = event.get("order_id")

    connection.execute(
        text(
            """
            INSERT INTO analytics.order_lifecycle_state (
                order_id,
                restaurant_id,
                restaurant_decision,
                restaurant_at,
                updated_at
            )
            VALUES (
                :order_id,
                :restaurant_id,
                :restaurant_decision,
                :restaurant_at,
                CURRENT_TIMESTAMP
            )
            ON CONFLICT (order_id)
            DO UPDATE SET
                restaurant_id = COALESCE(EXCLUDED.restaurant_id, analytics.order_lifecycle_state.restaurant_id),
                restaurant_decision = EXCLUDED.restaurant_decision,
                restaurant_at = EXCLUDED.restaurant_at,
                updated_at = CURRENT_TIMESTAMP;
            """
        ),
        {
            "order_id": order_id,
            "restaurant_id": event.get("restaurant_id"),
            "restaurant_decision": restaurant_decision,
            "restaurant_at": event_timestamp,
        },
    )

    if restaurant_decision == "accepted":
        increment_metric(connection, "restaurant_accepted_count", 1)

    elif restaurant_decision == "rejected":
        increment_metric(connection, "restaurant_rejected_count", 1)

        insert_alert(
            connection=connection,
            alert_type="RESTAURANT_REJECTED_ORDER",
            severity="MEDIUM",
            order_id=order_id,
            alert_message=f"Restaurant rejected order {order_id}.",
        )


def process_delivery_status_event(connection, event):
    """
    Process delivery status update event.
    """

    event_timestamp = parse_event_timestamp(event)
    delivery_status = event.get("delivery_status")
    order_id = event.get("order_id")

    timestamp_column_by_status = {
        "rider_assigned": "rider_assigned_at",
        "picked_up": "picked_up_at",
        "on_the_way": "on_the_way_at",
        "delivered": "delivered_at",
        "delivery_failed": "delivery_failed_at",
    }

    metric_by_status = {
        "rider_assigned": "rider_assigned_count",
        "picked_up": "picked_up_count",
        "on_the_way": "on_the_way_count",
        "delivered": "delivered_count",
        "delivery_failed": "delivery_failed_count",
    }

    timestamp_column = timestamp_column_by_status.get(delivery_status)

    if timestamp_column is None:
        return

    update_sql = f"""
        INSERT INTO analytics.order_lifecycle_state (
            order_id,
            restaurant_id,
            rider_id,
            latest_delivery_status,
            {timestamp_column},
            updated_at
        )
        VALUES (
            :order_id,
            :restaurant_id,
            :rider_id,
            :latest_delivery_status,
            :event_timestamp,
            CURRENT_TIMESTAMP
        )
        ON CONFLICT (order_id)
        DO UPDATE SET
            restaurant_id = COALESCE(EXCLUDED.restaurant_id, analytics.order_lifecycle_state.restaurant_id),
            rider_id = COALESCE(EXCLUDED.rider_id, analytics.order_lifecycle_state.rider_id),
            latest_delivery_status = EXCLUDED.latest_delivery_status,
            {timestamp_column} = EXCLUDED.{timestamp_column},
            updated_at = CURRENT_TIMESTAMP;
    """

    connection.execute(
        text(update_sql),
        {
            "order_id": order_id,
            "restaurant_id": event.get("restaurant_id"),
            "rider_id": event.get("rider_id"),
            "latest_delivery_status": delivery_status,
            "event_timestamp": event_timestamp,
        },
    )

    metric_name = metric_by_status.get(delivery_status)

    if metric_name:
        increment_metric(connection, metric_name, 1)

    if delivery_status == "delivery_failed":
        insert_alert(
            connection=connection,
            alert_type="DELIVERY_FAILED",
            severity="HIGH",
            order_id=order_id,
            alert_message=f"Delivery failed for order {order_id}.",
        )


def process_kafka_message(engine, message):
    """
    Process one Kafka message.
    """

    topic = message.topic()
    event = json.loads(message.value().decode("utf-8"))

    print(f"Processing topic={topic}, order_id={event.get('order_id')}")

    with engine.begin() as connection:
        if topic == "order_events":
            process_order_event(connection, event)

        elif topic == "payment_events":
            process_payment_event(connection, event)

        elif topic == "restaurant_events":
            process_restaurant_event(connection, event)

        elif topic == "delivery_status_events":
            process_delivery_status_event(connection, event)


def run_order_lifecycle_metrics_consumer():
    """
    Run Kafka consumer continuously.
    """

    print("Starting order lifecycle metrics consumer...")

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
        print("Consumer stopped by user.")

    finally:
        consumer.close()
        print("Kafka consumer closed.")


if __name__ == "__main__":
    run_order_lifecycle_metrics_consumer()