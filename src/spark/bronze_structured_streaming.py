import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    date_format,
)


KAFKA_TOPICS = [
    "order_events",
    "payment_events",
    "restaurant_events",
    "delivery_status_events",
    "rider_location_events",
    "customer_app_events",
]

BASE_DIR = Path(__file__).resolve().parents[2]

BRONZE_OUTPUT_PATH = str(BASE_DIR / "data_lake" / "bronze_spark")
CHECKPOINT_PATH = str(BASE_DIR / "data_lake" / "checkpoints" / "bronze_spark")


def get_kafka_bootstrap_servers():
    """
    Get Kafka bootstrap server.

    Local Mac connection:
        localhost:9092
    """

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def create_spark_session():
    """
    Create Spark session with Kafka connector package.
    """

    return (
        SparkSession.builder
        .appName("FoodDeliveryBronzeStructuredStreaming")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .getOrCreate()
    )


def read_kafka_stream(spark):
    """
    Read streaming events from Kafka topics.
    """

    topics = ",".join(KAFKA_TOPICS)

    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", get_kafka_bootstrap_servers())
        .option("subscribe", topics)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def build_bronze_dataframe(kafka_stream_df):
    """
    Convert raw Kafka stream into Bronze DataFrame.

    Kafka gives binary key and value columns.
    We cast them to string and preserve Kafka metadata.
    """

    return (
        kafka_stream_df
        .select(
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp"),
            col("key").cast("string").alias("key"),
            col("value").cast("string").alias("raw_value"),
            current_timestamp().alias("ingestion_timestamp"),
        )
        .withColumn(
            "ingestion_date",
            date_format(col("ingestion_timestamp"), "yyyy-MM-dd"),
        )
        .withColumn(
            "ingestion_hour",
            date_format(col("ingestion_timestamp"), "HH"),
        )
    )


def write_bronze_stream(bronze_df):
    """
    Write Bronze stream as Parquet files.
    """

    return (
        bronze_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", BRONZE_OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .partitionBy("topic", "ingestion_date", "ingestion_hour")
        .trigger(processingTime="10 seconds")
        .start()
    )


def run_bronze_structured_streaming():
    """
    Run Spark Structured Streaming Bronze ingestion job.
    """

    print("Starting Spark Structured Streaming Bronze ingestion...")
    print(f"Kafka bootstrap servers: {get_kafka_bootstrap_servers()}")
    print(f"Bronze output path: {BRONZE_OUTPUT_PATH}")
    print(f"Checkpoint path: {CHECKPOINT_PATH}")

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_stream_df = read_kafka_stream(spark)
    bronze_df = build_bronze_dataframe(kafka_stream_df)

    query = write_bronze_stream(bronze_df)

    print("Spark streaming query started.")
    print("Waiting for Kafka events...")

    query.awaitTermination()


if __name__ == "__main__":
    run_bronze_structured_streaming()