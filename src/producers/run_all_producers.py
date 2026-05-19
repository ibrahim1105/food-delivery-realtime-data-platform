from src.producers.coordinated_order_lifecycle_producer import (
    run_coordinated_order_lifecycle_producer,
)
from src.producers.customer_app_event_producer import (
    run_customer_app_event_producer,
)


def run_all_producers():
    """
    Run the main project producers.

    1. Coordinated order lifecycle producer:
       Creates realistic order/payment/restaurant/delivery events
       using the same order_id.

    2. Customer app event producer:
       Creates customer browsing and funnel behaviour events.
    """

    run_coordinated_order_lifecycle_producer(
        number_of_orders=20,
        sleep_seconds=0.3,
    )

    run_customer_app_event_producer(
        number_of_events=30,
        sleep_seconds=0.2,
    )


if __name__ == "__main__":
    run_all_producers()