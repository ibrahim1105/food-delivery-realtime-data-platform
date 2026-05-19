import random
import time
from uuid import uuid4

from src.utils.kafka_producer_utils import (
    create_kafka_producer,
    get_current_utc_timestamp,
    send_event,
    flush_producer,
)
from src.utils.load_reference_data import load_all_reference_data


TOPIC_NAME = "customer_app_events"

APP_EVENT_TYPES = [
    "app_open",
    "restaurant_view",
    "menu_item_view",
    "add_to_cart",
    "checkout_started",
    "order_placed",
    "cart_abandon",
]


def generate_customer_app_event(reference_data, event_number):
    """
    Generate one customer app behaviour event.
    """

    customers_df = reference_data["customers"]
    restaurants_df = reference_data["restaurants"]
    menu_items_df = reference_data["menu_items"]

    customer = customers_df.sample(1).iloc[0]
    restaurant = restaurants_df.sample(1).iloc[0]

    restaurant_menu_items = menu_items_df[
        menu_items_df["restaurant_id"] == restaurant["restaurant_id"]
    ]

    if restaurant_menu_items.empty:
        menu_item = menu_items_df.sample(1).iloc[0]
    else:
        menu_item = restaurant_menu_items.sample(1).iloc[0]

    session_id = f"SESS{random.randint(1, 99999999):08d}"

    return {
        "event_id": f"app_evt_{uuid4()}",
        "customer_id": customer["customer_id"],
        "session_id": session_id,
        "event_type": random.choice(APP_EVENT_TYPES),
        "restaurant_id": restaurant["restaurant_id"],
        "menu_item_id": menu_item["menu_item_id"],
        "event_timestamp": get_current_utc_timestamp(),
    }


def run_customer_app_event_producer(number_of_events=20, sleep_seconds=1):
    """
    Produce customer app events into Kafka.
    """

    print("Starting customer app event producer...")

    reference_data = load_all_reference_data()
    producer = create_kafka_producer()

    for event_number in range(1, number_of_events + 1):
        event = generate_customer_app_event(reference_data, event_number)

        send_event(
            producer=producer,
            topic=TOPIC_NAME,
            key=event["session_id"],
            event=event,
        )

        print(f"Produced customer app event: {event}")
        time.sleep(sleep_seconds)

    flush_producer(producer)
    print("Customer app event producer completed.")


if __name__ == "__main__":
    run_customer_app_event_producer()