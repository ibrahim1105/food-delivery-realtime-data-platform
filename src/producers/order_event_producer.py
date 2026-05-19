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


TOPIC_NAME = "order_events"

PAYMENT_METHODS = [
    "card",
    "cash",
    "apple_pay",
    "google_pay",
    "wallet",
]

ORDER_STATUSES = [
    "created",
    "accepted",
    "preparing",
]


def generate_order_event(reference_data, order_number):
    """
    Generate one realistic order event.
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

    quantity = random.randint(1, 4)
    item_price = float(menu_item["price"])
    food_amount = round(quantity * item_price, 2)

    delivery_fee = random.choice([5.0, 7.0, 9.0, 12.0])
    discount_amount = random.choice([0.0, 5.0, 10.0, 15.0])

    order_total = round(max(food_amount + delivery_fee - discount_amount, 1.0), 2)

    order_id = f"ORD{order_number:08d}"

    return {
        "event_id": f"order_evt_{uuid4()}",
        "event_type": "order_created",
        "order_id": order_id,
        "customer_id": customer["customer_id"],
        "restaurant_id": restaurant["restaurant_id"],
        "menu_item_id": menu_item["menu_item_id"],
        "quantity": quantity,
        "item_price": item_price,
        "food_amount": food_amount,
        "delivery_fee": delivery_fee,
        "discount_amount": discount_amount,
        "order_total": order_total,
        "payment_method": random.choice(PAYMENT_METHODS),
        "order_status": random.choice(ORDER_STATUSES),
        "event_timestamp": get_current_utc_timestamp(),
    }


def run_order_event_producer(number_of_events=20, sleep_seconds=1):
    """
    Produce order events into Kafka.
    """

    print("Starting order event producer...")

    reference_data = load_all_reference_data()
    producer = create_kafka_producer()

    for order_number in range(1, number_of_events + 1):
        event = generate_order_event(reference_data, order_number)

        send_event(
            producer=producer,
            topic=TOPIC_NAME,
            key=event["order_id"],
            event=event,
        )

        print(f"Produced order event: {event}")
        time.sleep(sleep_seconds)

    flush_producer(producer)
    print("Order event producer completed.")


if __name__ == "__main__":
    run_order_event_producer()