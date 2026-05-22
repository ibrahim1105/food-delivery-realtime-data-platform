# Milestone 9: Spark Structured Streaming

## Objective

The goal of Milestone 9 is to add Apache Spark Structured Streaming to the Food Delivery Real-Time Data Platform.

Until now, we used Python Kafka consumers for operational metrics and dashboard-serving tables.

In this milestone, Spark will read streaming data from Kafka and write it into the lakehouse Bronze layer.

The flow becomes:

```text
Kafka producers
        ↓
Kafka topics
        ↓
Spark Structured Streaming
        ↓
data_lake/bronze_spark/
```

## Why Spark Structured Streaming?

Python Kafka consumers are useful for simple real-time metrics.

Spark Structured Streaming is used when we need scalable streaming data processing.

Spark can handle:

```text
high-volume streaming data
multiple Kafka topics
schema parsing
micro-batch processing
checkpointing
fault tolerance
Parquet output
future Silver and Gold transformations
```

## Where This Fits in the Roadmap

This milestone continues the original project roadmap:

```text
Kafka producers
Kafka consumers
Bronze ingestion
Spark Structured Streaming
Silver cleaning
Gold aggregations
dbt
Airflow
final dashboard/documentation
```

Milestone 9 focuses specifically on Spark reading from Kafka and writing Bronze lakehouse files.

## What Spark Structured Streaming Means

Structured Streaming is Spark's streaming engine.

It treats streaming data like a continuously growing table.

Kafka keeps receiving events.

Spark continuously reads those events in small batches called micro-batches.

Example:

```text
Every few seconds:
    read new Kafka messages
    parse JSON
    add metadata
    write to Parquet
```

## Topics Read by Spark

Spark will read from:

```text
order_events
payment_events
restaurant_events
delivery_status_events
rider_location_events
customer_app_events
```

## Output Location

Spark will write to:

```text
data_lake/bronze_spark/
```

Each topic will have its own folder:

```text
data_lake/bronze_spark/topic=order_events/
data_lake/bronze_spark/topic=payment_events/
data_lake/bronze_spark/topic=customer_app_events/
```

## Output Format

Spark will write Bronze data as:

```text
Parquet
```

Parquet is columnar, compressed, and much better for analytics than raw JSON.

## Checkpointing

Spark streaming needs checkpointing.

Checkpointing stores progress information.

This helps Spark know what it has already processed.

Checkpoint folders will be stored here:

```text
data_lake/checkpoints/bronze_spark/
```

## Files Created

```text
src/spark/bronze_structured_streaming.py
docs/milestone_9_spark_structured_streaming.md
docs/spark_streaming_design.md
docs/milestone_9_runbook.md
```

## Required Python Packages

```bash
python -m pip install pyspark pyarrow
```

If using `python3`:

```bash
python3 -m pip install pyspark pyarrow
```

## Completion Criteria

Milestone 9 is complete when:

```text
PySpark is installed
Spark streaming job starts successfully
Spark reads from Kafka topics
Spark writes Bronze Parquet files
Checkpoint folders are created
Parquet files can be inspected
```
