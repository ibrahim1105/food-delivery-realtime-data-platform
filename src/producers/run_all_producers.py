from src.producers.coordinated_order_lifecycle_producer import (
    run_coordinated_order_lifecycle_producer,
)


def run_all_producers():
    """
    Run the main realistic event producer.

    This producer creates complete order lifecycle events where the same order_id
    flows through order, payment, restaurant, rider, and delivery topics.
    """

    run_coordinated_order_lifecycle_producer(
        number_of_orders=20,
        sleep_seconds=0.3,
    )


if __name__ == "__main__":
    run_all_producers()