from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    countDistinct,
    current_timestamp,
    lit,
    round,
    sum,
    when,
)


BASE_DIR = Path(__file__).resolve().parents[2]

SILVER_BASE_PATH = BASE_DIR / "data_lake" / "silver"
GOLD_BASE_PATH = BASE_DIR / "data_lake" / "gold"


def create_spark_session():
    """
    Create Spark session for Gold aggregations.
    """

    return (
        SparkSession.builder
        .appName("FoodDeliveryGoldAggregations")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def path_exists(path):
    """
    Check whether a path exists.
    """

    return Path(path).exists()


def read_silver_topic(spark, topic_name):
    """
    Read valid Silver records for one topic.
    """

    topic_path = SILVER_BASE_PATH / topic_name / "valid"

    if not path_exists(topic_path):
        print(f"Silver valid path not found for topic={topic_name}: {topic_path}")
        return None

    return spark.read.parquet(str(topic_path))


def write_gold_dataset(df, dataset_name):
    """
    Write one Gold dataset.
    """

    output_path = GOLD_BASE_PATH / dataset_name

    (
        df.write
        .mode("overwrite")
        .parquet(str(output_path))
    )

    print(f"Gold dataset written: {dataset_name} → {output_path}")


def build_order_summary(order_df):
    """
    Create Gold order summary.
    """

    return (
        order_df.agg(
            count("*").alias("total_orders"),
            countDistinct("customer_id").alias("unique_customers"),
            countDistinct("restaurant_id").alias("unique_restaurants"),
            sum("order_total").alias("total_revenue"),
            avg("order_total").alias("average_order_value"),
            avg("delivery_fee").alias("average_delivery_fee"),
            avg("discount_amount").alias("average_discount_amount"),
        )
        .withColumn("total_revenue", round(col("total_revenue"), 2))
        .withColumn("average_order_value", round(col("average_order_value"), 2))
        .withColumn("average_delivery_fee", round(col("average_delivery_fee"), 2))
        .withColumn("average_discount_amount", round(col("average_discount_amount"), 2))
        .withColumn("gold_processed_at", current_timestamp())
    )


def build_payment_summary(payment_df):
    """
    Create Gold payment summary by payment status and method.
    """

    return (
        payment_df.groupBy("payment_status", "payment_method")
        .agg(
            count("*").alias("payment_count"),
            sum("amount").alias("total_payment_amount"),
            avg("amount").alias("average_payment_amount"),
        )
        .withColumn("total_payment_amount", round(col("total_payment_amount"), 2))
        .withColumn("average_payment_amount", round(col("average_payment_amount"), 2))
        .withColumn("gold_processed_at", current_timestamp())
    )


def build_customer_funnel_summary(customer_app_df):
    """
    Create Gold customer funnel summary by event type.
    """

    return (
        customer_app_df.groupBy("event_type")
        .agg(
            count("*").alias("event_count"),
            countDistinct("customer_id").alias("unique_customers"),
            countDistinct("session_id").alias("unique_sessions"),
        )
        .withColumn("gold_processed_at", current_timestamp())
    )


def build_rider_performance_summary(delivery_status_df):
    """
    Create Gold rider performance summary from delivery status events.
    """

    return (
        delivery_status_df.groupBy("rider_id")
        .agg(
            count(
                when(col("delivery_status") == "rider_assigned", True)
            ).alias("assigned_count"),
            count(
                when(col("delivery_status") == "picked_up", True)
            ).alias("picked_up_count"),
            count(
                when(col("delivery_status") == "on_the_way", True)
            ).alias("on_the_way_count"),
            count(
                when(col("delivery_status") == "delivered", True)
            ).alias("delivered_count"),
            count(
                when(col("delivery_status") == "delivery_failed", True)
            ).alias("delivery_failed_count"),
            countDistinct("order_id").alias("unique_orders_handled"),
        )
        .withColumn("gold_processed_at", current_timestamp())
    )


def build_restaurant_order_summary(order_df):
    """
    Create Gold restaurant performance summary from order events.
    """

    return (
        order_df.groupBy("restaurant_id")
        .agg(
            count("*").alias("order_count"),
            countDistinct("customer_id").alias("unique_customers"),
            sum("order_total").alias("total_revenue"),
            avg("order_total").alias("average_order_value"),
        )
        .withColumn("total_revenue", round(col("total_revenue"), 2))
        .withColumn("average_order_value", round(col("average_order_value"), 2))
        .withColumn("gold_processed_at", current_timestamp())
    )


def build_restaurant_decision_summary(restaurant_df):
    """
    Create restaurant acceptance/rejection summary.
    """

    return (
        restaurant_df.groupBy("restaurant_id", "restaurant_decision")
        .agg(
            count("*").alias("decision_count"),
            avg("average_prep_time_minutes").alias("average_prep_time_minutes"),
        )
        .withColumn(
            "average_prep_time_minutes",
            round(col("average_prep_time_minutes"), 2),
        )
        .withColumn("gold_processed_at", current_timestamp())
    )


def run_gold_aggregations():
    """
    Run all Gold aggregation jobs.
    """

    print("Starting Gold aggregation job...")
    print(f"Reading Silver data from: {SILVER_BASE_PATH}")
    print(f"Writing Gold data to: {GOLD_BASE_PATH}")

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    order_df = read_silver_topic(spark, "order_events")
    payment_df = read_silver_topic(spark, "payment_events")
    customer_app_df = read_silver_topic(spark, "customer_app_events")
    delivery_status_df = read_silver_topic(spark, "delivery_status_events")
    restaurant_df = read_silver_topic(spark, "restaurant_events")

    if order_df is not None:
        order_summary_df = build_order_summary(order_df)
        write_gold_dataset(order_summary_df, "order_summary")

        restaurant_order_summary_df = build_restaurant_order_summary(order_df)
        write_gold_dataset(
            restaurant_order_summary_df,
            "restaurant_order_summary",
        )

    if payment_df is not None:
        payment_summary_df = build_payment_summary(payment_df)
        write_gold_dataset(payment_summary_df, "payment_summary")

    if customer_app_df is not None:
        customer_funnel_summary_df = build_customer_funnel_summary(customer_app_df)
        write_gold_dataset(
            customer_funnel_summary_df,
            "customer_funnel_summary",
        )

    if delivery_status_df is not None:
        rider_performance_summary_df = build_rider_performance_summary(
            delivery_status_df,
        )
        write_gold_dataset(
            rider_performance_summary_df,
            "rider_performance_summary",
        )

    if restaurant_df is not None:
        restaurant_decision_summary_df = build_restaurant_decision_summary(
            restaurant_df,
        )
        write_gold_dataset(
            restaurant_decision_summary_df,
            "restaurant_decision_summary",
        )

    print("Gold aggregation job completed.")

    spark.stop()


if __name__ == "__main__":
    run_gold_aggregations()