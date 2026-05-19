import random
import time
from uuid import uuid4

from src.utils.kafka_producer_utils import (
    create_kafka_producer,
    get_current_utc_timestamp,
    send_event,
    flush_producer,
)
from src.utils.load_reference_data import load_riders


TOPIC_NAME = "rider_location_events"

CITY_COORDINATES = {
    "Dubai": (25.2048, 55.2708),
    "Sharjah": (25.3463, 55.4209),
    "Abu Dhabi": (24.4539, 54.3773),
}


def generate_rider_location_event(riders_df):
    """
    Generate one rider location event.
    """

    rider = riders_df.sample(1).iloc[0]

    base_latitude, base_longitude = CITY_COORDINATES.get(
        rider["city"],
        (25.2048, 55.2708),
    )

    latitude = round(base_latitude + random.uniform(-0.05, 0.05), 6)
    longitude = round(base_longitude + random.uniform(-0.05, 0.05), 6)

    order_id = f"ORD{random.randint(1, 99999999):08d}"

    return {
        "event_id": f"location_evt_{uuid4()}",
        "rider_id": rider["rider_id"],
        "order_id": order_id,
        "latitude": latitude,
        "longitude": longitude,
        "speed_kmph": round(random.uniform(0, 80), 2),
        "event_timestamp": get_current_utc_timestamp(),
    }


def run_rider_location_producer(number_of_events=20, sleep_seconds=1):
    """
    Produce rider location events into Kafka.
    """

    print("Starting rider location producer...")

    riders_df = load_riders()
    producer = create_kafka_producer()

    for _ in range(number_of_events):
        event = generate_rider_location_event(riders_df)

        send_event(
            producer=producer,
            topic=TOPIC_NAME,
            key=event["rider_id"],
            event=event,
        )

        print(f"Produced rider location event: {event}")
        time.sleep(sleep_seconds)

    flush_producer(producer)
    print("Rider location producer completed.")


if __name__ == "__main__":
    run_rider_location_producer()