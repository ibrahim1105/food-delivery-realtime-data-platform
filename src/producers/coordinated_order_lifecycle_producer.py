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


PAYMENT_METHODS = [
    "card",
    "cash",
    "apple_pay",
    "google_pay",
    "wallet",
]

PAYMENT_FAILURE_REASONS = [
    "insufficient_funds",
    "card_declined",
    "payment_gateway_timeout",
    "fraud_check_failed",
    "invalid_card",
]

DELIVERY_STATUSES = [
    "rider_assigned",
    "picked_up",
    "on_the_way",
    "delivered",
]


def choose_customer(reference_data):
    """
    Select one random customer from reference data.
    """

    return reference_data["customers"].sample(1).iloc[0]


def choose_restaurant(reference_data):
    """
    Select one random active restaurant from reference data.
    """

    restaurants_df = reference_data["restaurants"]

    active_restaurants_df = restaurants_df[
        restaurants_df["is_active"] == True
    ]

    if active_restaurants_df.empty:
        return restaurants_df.sample(1).iloc[0]

    return active_restaurants_df.sample(1).iloc[0]


def choose_menu_item_for_restaurant(reference_data, restaurant_id):
    """
    Select one available menu item for the selected restaurant.
    """

    menu_items_df = reference_data["menu_items"]

    restaurant_items_df = menu_items_df[
        (menu_items_df["restaurant_id"] == restaurant_id)
        & (menu_items_df["is_available"] == True)
    ]

    if restaurant_items_df.empty:
        restaurant_items_df = menu_items_df[
            menu_items_df["restaurant_id"] == restaurant_id
        ]

    if restaurant_items_df.empty:
        return menu_items_df.sample(1).iloc[0]

    return restaurant_items_df.sample(1).iloc[0]


def choose_rider(reference_data):
    """
    Select one available rider if possible.
    """

    riders_df = reference_data["riders"]

    available_riders_df = riders_df[
        riders_df["status"] == "available"
    ]

    if available_riders_df.empty:
        return riders_df.sample(1).iloc[0]

    return available_riders_df.sample(1).iloc[0]


def build_order_created_event(order_id, customer, restaurant, menu_item):
    """
    Build the initial order_created event.
    """

    quantity = random.randint(1, 4)
    item_price = float(menu_item["price"])
    food_amount = round(quantity * item_price, 2)

    delivery_fee = random.choice([5.0, 7.0, 9.0, 12.0])
    discount_amount = random.choice([0.0, 5.0, 10.0, 15.0])

    order_total = round(
        max(food_amount + delivery_fee - discount_amount, 1.0),
        2
    )

    payment_method = random.choice(PAYMENT_METHODS)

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
        "payment_method": payment_method,
        "order_status": "created",
        "event_timestamp": get_current_utc_timestamp(),
    }


def build_payment_event(order_event):
    """
    Build payment event for the same order_id.
    """

    payment_status = random.choices(
        ["success", "failed"],
        weights=[88, 12],
        k=1,
    )[0]

    failure_reason = None

    if payment_status == "failed":
        failure_reason = random.choice(PAYMENT_FAILURE_REASONS)

    return {
        "event_id": f"payment_evt_{uuid4()}",
        "event_type": f"payment_{payment_status}",
        "payment_id": f"PAY{random.randint(1, 99999999):08d}",
        "order_id": order_event["order_id"],
        "customer_id": order_event["customer_id"],
        "payment_method": order_event["payment_method"],
        "payment_status": payment_status,
        "amount": order_event["order_total"],
        "failure_reason": failure_reason,
        "event_timestamp": get_current_utc_timestamp(),
    }


def build_restaurant_event(order_event):
    """
    Build restaurant acceptance/rejection event for the same order_id.
    """

    restaurant_decision = random.choices(
        ["accepted", "rejected"],
        weights=[94, 6],
        k=1,
    )[0]

    event_type = f"restaurant_{restaurant_decision}"

    return {
        "event_id": f"restaurant_evt_{uuid4()}",
        "event_type": event_type,
        "order_id": order_event["order_id"],
        "restaurant_id": order_event["restaurant_id"],
        "average_prep_time_minutes": random.randint(10, 50),
        "restaurant_decision": restaurant_decision,
        "is_accepting_orders": restaurant_decision == "accepted",
        "event_timestamp": get_current_utc_timestamp(),
    }


def build_delivery_status_event(order_event, rider, delivery_status):
    """
    Build delivery status event for the same order_id.
    """

    return {
        "event_id": f"delivery_evt_{uuid4()}",
        "event_type": "delivery_status_update",
        "order_id": order_event["order_id"],
        "restaurant_id": order_event["restaurant_id"],
        "rider_id": rider["rider_id"],
        "delivery_status": delivery_status,
        "event_timestamp": get_current_utc_timestamp(),
    }


def build_rider_location_event(order_event, rider):
    """
    Build one rider location event for the same order_id.
    """

    city_coordinates = {
        "Dubai": (25.2048, 55.2708),
        "Sharjah": (25.3463, 55.4209),
        "Abu Dhabi": (24.4539, 54.3773),
    }

    base_latitude, base_longitude = city_coordinates.get(
        rider["city"],
        (25.2048, 55.2708),
    )

    return {
        "event_id": f"location_evt_{uuid4()}",
        "event_type": "rider_location_update",
        "order_id": order_event["order_id"],
        "rider_id": rider["rider_id"],
        "latitude": round(base_latitude + random.uniform(-0.05, 0.05), 6),
        "longitude": round(base_longitude + random.uniform(-0.05, 0.05), 6),
        "speed_kmph": round(random.uniform(10, 70), 2),
        "event_timestamp": get_current_utc_timestamp(),
    }


def produce_order_lifecycle(producer, reference_data, order_number, sleep_seconds):
    """
    Produce one complete order lifecycle.
    """

    order_id = f"ORD{order_number:08d}"

    customer = choose_customer(reference_data)
    restaurant = choose_restaurant(reference_data)
    menu_item = choose_menu_item_for_restaurant(
        reference_data,
        restaurant["restaurant_id"]
    )
    rider = choose_rider(reference_data)

    order_event = build_order_created_event(
        order_id=order_id,
        customer=customer,
        restaurant=restaurant,
        menu_item=menu_item,
    )

    send_event(
        producer=producer,
        topic="order_events",
        key=order_id,
        event=order_event,
    )

    print(f"Produced order_created for {order_id}")
    time.sleep(sleep_seconds)

    payment_event = build_payment_event(order_event)

    send_event(
        producer=producer,
        topic="payment_events",
        key=order_id,
        event=payment_event,
    )

    print(f"Produced {payment_event['event_type']} for {order_id}")
    time.sleep(sleep_seconds)

    if payment_event["payment_status"] == "failed":
        print(f"Stopping lifecycle for {order_id} because payment failed.")
        return

    restaurant_event = build_restaurant_event(order_event)

    send_event(
        producer=producer,
        topic="restaurant_events",
        key=order_id,
        event=restaurant_event,
    )

    print(f"Produced {restaurant_event['event_type']} for {order_id}")
    time.sleep(sleep_seconds)

    if restaurant_event["restaurant_decision"] == "rejected":
        print(f"Stopping lifecycle for {order_id} because restaurant rejected.")
        return

    for delivery_status in DELIVERY_STATUSES:
        delivery_event = build_delivery_status_event(
            order_event=order_event,
            rider=rider,
            delivery_status=delivery_status,
        )

        send_event(
            producer=producer,
            topic="delivery_status_events",
            key=order_id,
            event=delivery_event,
        )

        print(f"Produced delivery status {delivery_status} for {order_id}")
        time.sleep(sleep_seconds)

        rider_location_event = build_rider_location_event(
            order_event=order_event,
            rider=rider,
        )

        send_event(
            producer=producer,
            topic="rider_location_events",
            key=rider["rider_id"],
            event=rider_location_event,
        )

        print(f"Produced rider location update for {order_id}")
        time.sleep(sleep_seconds)

    print(f"Completed lifecycle for {order_id}")


def run_coordinated_order_lifecycle_producer(
    number_of_orders=10,
    sleep_seconds=0.5,
):
    """
    Produce multiple coordinated order lifecycles.
    """

    print("Starting coordinated order lifecycle producer...")

    reference_data = load_all_reference_data()
    producer = create_kafka_producer()

    for order_number in range(1, number_of_orders + 1):
        produce_order_lifecycle(
            producer=producer,
            reference_data=reference_data,
            order_number=order_number,
            sleep_seconds=sleep_seconds,
        )

    flush_producer(producer)

    print("Coordinated order lifecycle producer completed.")


if __name__ == "__main__":
    run_coordinated_order_lifecycle_producer()