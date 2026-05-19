import random
import time
from uuid import uuid4

from src.utils.kafka_producer_utils import (
    create_kafka_producer,
    get_current_utc_timestamp,
    send_event,
    flush_producer,
)
from src.utils.load_reference_data import load_restaurants


TOPIC_NAME = "restaurant_events"

RESTAURANT_EVENT_TYPES = [
    "restaurant_opened",
    "restaurant_closed",
    "restaurant_busy",
    "prep_time_increased",
    "prep_time_normal",
]


def generate_restaurant_event(restaurants_df):
    """
    Generate one restaurant operational event.
    """

    restaurant = restaurants_df.sample(1).iloc[0]
    event_type = random.choice(RESTAURANT_EVENT_TYPES)

    is_accepting_orders = event_type not in ["restaurant_closed"]

    return {
        "event_id": f"restaurant_evt_{uuid4()}",
        "restaurant_id": restaurant["restaurant_id"],
        "event_type": event_type,
        "average_prep_time_minutes": random.randint(10, 60),
        "is_accepting_orders": is_accepting_orders,
        "event_timestamp": get_current_utc_timestamp(),
    }


def run_restaurant_event_producer(number_of_events=20, sleep_seconds=1):
    """
    Produce restaurant operational events into Kafka.
    """

    print("Starting restaurant event producer...")

    restaurants_df = load_restaurants()
    producer = create_kafka_producer()

    for _ in range(number_of_events):
        event = generate_restaurant_event(restaurants_df)

        send_event(
            producer=producer,
            topic=TOPIC_NAME,
            key=event["restaurant_id"],
            event=event,
        )

        print(f"Produced restaurant event: {event}")
        time.sleep(sleep_seconds)

    flush_producer(producer)
    print("Restaurant event producer completed.")


if __name__ == "__main__":
    run_restaurant_event_producer()