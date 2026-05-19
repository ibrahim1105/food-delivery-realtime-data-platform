import random
import time
from uuid import uuid4

from src.utils.kafka_producer_utils import (
    create_kafka_producer,
    get_current_utc_timestamp,
    send_event,
    flush_producer,
)
from src.utils.load_reference_data import load_customers


TOPIC_NAME = "payment_events"

PAYMENT_METHODS = [
    "card",
    "cash",
    "apple_pay",
    "google_pay",
    "wallet",
]

PAYMENT_STATUSES = [
    "success",
    "failed",
    "pending",
    "refunded",
]

FAILURE_REASONS = [
    "insufficient_funds",
    "card_declined",
    "payment_gateway_timeout",
    "fraud_check_failed",
    "invalid_card",
]


def generate_payment_event(customers_df, payment_number):
    """
    Generate one payment event.
    """

    customer = customers_df.sample(1).iloc[0]

    payment_status = random.choices(
        PAYMENT_STATUSES,
        weights=[80, 12, 5, 3],
        k=1,
    )[0]

    failure_reason = None

    if payment_status == "failed":
        failure_reason = random.choice(FAILURE_REASONS)

    order_id = f"ORD{random.randint(1, 99999999):08d}"
    payment_id = f"PAY{payment_number:08d}"

    return {
        "event_id": f"payment_evt_{uuid4()}",
        "event_type": "payment_event",
        "payment_id": payment_id,
        "order_id": order_id,
        "customer_id": customer["customer_id"],
        "payment_method": random.choice(PAYMENT_METHODS),
        "payment_status": payment_status,
        "amount": round(random.uniform(20.0, 250.0), 2),
        "failure_reason": failure_reason,
        "event_timestamp": get_current_utc_timestamp(),
    }


def run_payment_event_producer(number_of_events=20, sleep_seconds=1):
    """
    Produce payment events into Kafka.
    """

    print("Starting payment event producer...")

    customers_df = load_customers()
    producer = create_kafka_producer()

    for payment_number in range(1, number_of_events + 1):
        event = generate_payment_event(customers_df, payment_number)

        send_event(
            producer=producer,
            topic=TOPIC_NAME,
            key=event["payment_id"],
            event=event,
        )

        print(f"Produced payment event: {event}")
        time.sleep(sleep_seconds)

    flush_producer(producer)
    print("Payment event producer completed.")


if __name__ == "__main__":
    run_payment_event_producer()