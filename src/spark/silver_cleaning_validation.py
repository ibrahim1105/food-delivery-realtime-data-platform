from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    current_timestamp,
    from_json,
    lit,
    to_timestamp,
    when,
)
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


BASE_DIR = Path(__file__).resolve().parents[2]

BRONZE_SPARK_PATH = str(BASE_DIR / "data_lake" / "bronze_spark")
SILVER_BASE_PATH = str(BASE_DIR / "data_lake" / "silver")


def create_spark_session():
    """
    Create Spark session for Silver cleaning and validation.
    """

    return (
        SparkSession.builder
        .appName("FoodDeliverySilverCleaningValidation")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def create_common_schema(extra_fields):
    """
    Create a common event schema plus topic-specific fields.
    """

    common_fields = [
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_timestamp", StringType(), True),
    ]

    return StructType(common_fields + extra_fields)


ORDER_SCHEMA = create_common_schema(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("restaurant_id", StringType(), True),
        StructField("menu_item_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("item_price", DoubleType(), True),
        StructField("food_amount", DoubleType(), True),
        StructField("delivery_fee", DoubleType(), True),
        StructField("discount_amount", DoubleType(), True),
        StructField("order_total", DoubleType(), True),
        StructField("payment_method", StringType(), True),
        StructField("order_status", StringType(), True),
    ]
)


PAYMENT_SCHEMA = create_common_schema(
    [
        StructField("payment_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("payment_status", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("failure_reason", StringType(), True),
    ]
)


RESTAURANT_SCHEMA = create_common_schema(
    [
        StructField("order_id", StringType(), True),
        StructField("restaurant_id", StringType(), True),
        StructField("average_prep_time_minutes", IntegerType(), True),
        StructField("restaurant_decision", StringType(), True),
        StructField("is_accepting_orders", BooleanType(), True),
    ]
)


DELIVERY_STATUS_SCHEMA = create_common_schema(
    [
        StructField("order_id", StringType(), True),
        StructField("restaurant_id", StringType(), True),
        StructField("rider_id", StringType(), True),
        StructField("delivery_status", StringType(), True),
    ]
)


RIDER_LOCATION_SCHEMA = create_common_schema(
    [
        StructField("order_id", StringType(), True),
        StructField("rider_id", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("speed_kmph", DoubleType(), True),
    ]
)


CUSTOMER_APP_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("restaurant_id", StringType(), True),
        StructField("menu_item_id", StringType(), True),
        StructField("event_timestamp", StringType(), True),
    ]
)


TOPIC_CONFIGS = {
    "order_events": {
        "schema": ORDER_SCHEMA,
        "required_columns": [
            "event_id",
            "order_id",
            "customer_id",
            "restaurant_id",
            "order_total",
            "event_timestamp",
        ],
        "positive_number_checks": [
            ("order_total", "order_total must be greater than 0"),
        ],
    },
    "payment_events": {
        "schema": PAYMENT_SCHEMA,
        "required_columns": [
            "event_id",
            "payment_id",
            "order_id",
            "payment_status",
            "amount",
            "event_timestamp",
        ],
        "positive_or_zero_checks": [
            ("amount", "amount must be greater than or equal to 0"),
        ],
    },
    "restaurant_events": {
        "schema": RESTAURANT_SCHEMA,
        "required_columns": [
            "event_id",
            "order_id",
            "restaurant_id",
            "restaurant_decision",
            "event_timestamp",
        ],
    },
    "delivery_status_events": {
        "schema": DELIVERY_STATUS_SCHEMA,
        "required_columns": [
            "event_id",
            "order_id",
            "rider_id",
            "delivery_status",
            "event_timestamp",
        ],
    },
    "rider_location_events": {
        "schema": RIDER_LOCATION_SCHEMA,
        "required_columns": [
            "event_id",
            "order_id",
            "rider_id",
            "latitude",
            "longitude",
            "event_timestamp",
        ],
    },
    "customer_app_events": {
        "schema": CUSTOMER_APP_SCHEMA,
        "required_columns": [
            "event_id",
            "session_id",
            "customer_id",
            "event_type",
            "event_timestamp",
        ],
    },
}


def read_bronze_data(spark):
    """
    Read Bronze Spark Parquet data.
    """

    return spark.read.parquet(BRONZE_SPARK_PATH)


def parse_topic_events(bronze_df, topic_name, schema):
    """
    Filter one topic and parse raw_value JSON.
    """

    topic_df = bronze_df.filter(col("topic") == topic_name)

    parsed_df = topic_df.withColumn(
        "parsed_event",
        from_json(col("raw_value"), schema),
    )

    business_columns = [
        col("parsed_event.*"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("key"),
        col("kafka_timestamp"),
        col("ingestion_timestamp"),
        col("ingestion_date"),
        col("ingestion_hour"),
    ]

    return parsed_df.select(*business_columns)


def add_validation_columns(df, config):
    """
    Add validation flags and rejection reason.
    """

    validation_errors = []

    for required_column in config.get("required_columns", []):
        validation_errors.append(
            when(
                col(required_column).isNull(),
                lit(f"{required_column} is missing"),
            )
        )

    for column_name, error_message in config.get("positive_number_checks", []):
        validation_errors.append(
            when(
                col(column_name) <= 0,
                lit(error_message),
            )
        )

    for column_name, error_message in config.get("positive_or_zero_checks", []):
        validation_errors.append(
            when(
                col(column_name) < 0,
                lit(error_message),
            )
        )

    if validation_errors:
        rejection_reason = concat_ws(
            "; ",
            *validation_errors,
        )
    else:
        rejection_reason = lit("")

    validated_df = (
        df.withColumn(
            "event_timestamp_clean",
            to_timestamp(col("event_timestamp")),
        )
        .withColumn("silver_processed_at", current_timestamp())
        .withColumn("rejection_reason", rejection_reason)
        .withColumn(
            "is_valid",
            col("rejection_reason") == "",
        )
    )

    return validated_df


def write_silver_outputs(validated_df, topic_name):
    """
    Write valid and rejected Silver records.
    """

    valid_output_path = f"{SILVER_BASE_PATH}/{topic_name}/valid"
    rejected_output_path = f"{SILVER_BASE_PATH}/{topic_name}/rejected"

    valid_df = validated_df.filter(col("is_valid") == True)
    rejected_df = validated_df.filter(col("is_valid") == False)

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    print(
        f"{topic_name}: valid_count={valid_count}, "
        f"rejected_count={rejected_count}"
    )

    if valid_count > 0:
        (
            valid_df.write
            .mode("overwrite")
            .parquet(valid_output_path)
        )

    if rejected_count > 0:
        (
            rejected_df.write
            .mode("overwrite")
            .parquet(rejected_output_path)
        )


def process_topic(bronze_df, topic_name, config):
    """
    Process one Kafka topic from Bronze to Silver.
    """

    print(f"Processing topic: {topic_name}")

    parsed_df = parse_topic_events(
        bronze_df=bronze_df,
        topic_name=topic_name,
        schema=config["schema"],
    )

    if parsed_df.rdd.isEmpty():
        print(f"No records found for topic: {topic_name}")
        return

    validated_df = add_validation_columns(
        df=parsed_df,
        config=config,
    )

    write_silver_outputs(
        validated_df=validated_df,
        topic_name=topic_name,
    )


def run_silver_cleaning_validation():
    """
    Run Silver cleaning and validation job.
    """

    print("Starting Silver cleaning and validation job...")
    print(f"Reading Bronze data from: {BRONZE_SPARK_PATH}")
    print(f"Writing Silver data to: {SILVER_BASE_PATH}")

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    bronze_df = read_bronze_data(spark)

    for topic_name, config in TOPIC_CONFIGS.items():
        process_topic(
            bronze_df=bronze_df,
            topic_name=topic_name,
            config=config,
        )

    print("Silver cleaning and validation job completed.")

    spark.stop()


if __name__ == "__main__":
    run_silver_cleaning_validation()