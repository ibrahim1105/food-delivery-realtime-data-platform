from src.producers.order_event_producer import run_order_event_producer
from src.producers.payment_event_producer import run_payment_event_producer
from src.producers.customer_app_event_producer import run_customer_app_event_producer
from src.producers.rider_location_producer import run_rider_location_producer
from src.producers.restaurant_event_producer import run_restaurant_event_producer
from src.producers.delivery_status_event_producer import run_delivery_status_event_producer


def run_all_producers():
    """
    Run all event producers.

    This is useful for quickly generating sample events across all Kafka topics.
    """

    run_order_event_producer(number_of_events=50, sleep_seconds=0.5)
    run_payment_event_producer(number_of_events=50, sleep_seconds=0.5)
    run_customer_app_event_producer(number_of_events=50, sleep_seconds=0.5)
    run_rider_location_producer(number_of_events=50, sleep_seconds=0.5)
    run_restaurant_event_producer(number_of_events=50, sleep_seconds=0.5)
    run_delivery_status_event_producer(number_of_events=50, sleep_seconds=0.5)


if __name__ == "__main__":
    run_all_producers()