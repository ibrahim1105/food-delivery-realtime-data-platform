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


TOPIC_NAME = "delivery_status_events"

DELIVERY_STATUSES = [
    "rider_assigned",
    "picked_up",
    "on_the_way",
    "delivered",
    "delivery_failed",
]


def generate_delivery_status_event(reference_data):
    """
    Generate one delivery status event.
    """

    restaurants_df = reference_data["restaurants"]
    riders_df = reference_data["riders"]

    restaurant = restaurants_df.sample(1).iloc[0]
    rider = riders_df.sample(1).iloc[0]

    order_id = f"ORD{random.randint(1, 99999999):08d}"

    return {
        "event_id": f"delivery_evt_{uuid4()}",
        "order_id": order_id,
        "restaurant_id": restaurant["restaurant_id"],
        "rider_id": rider["rider_id"],
        "delivery_status": random.choice(DELIVERY_STATUSES),
        "event_timestamp": get_current_utc_timestamp(),
    }


def run_delivery_status_event_producer(number_of_events=20, sleep_seconds=1):
    """
    Produce delivery status events into Kafka.
    """

    print("Starting delivery status event producer...")

    reference_data = load_all_reference_data()
    producer = create_kafka_producer()

    for _ in range(number_of_events):
        event = generate_delivery_status_event(reference_data)

        send_event(
            producer=producer,
            topic=TOPIC_NAME,
            key=event["order_id"],
            event=event,
        )

        print(f"Produced delivery status event: {event}")
        time.sleep(sleep_seconds)

    flush_producer(producer)
    print("Delivery status event producer completed.")


if __name__ == "__main__":
    run_delivery_status_event_producer()