# Spark Structured Streaming Design

## Purpose

This document explains how Spark Structured Streaming is used in this project.

The goal is to build a scalable streaming ingestion layer from Kafka into the lakehouse.

## Why Not Only Python Consumers?

Python consumers are good for simple operational metrics.

However, Python consumers are not ideal for large-scale lakehouse transformations.

Spark is better for:

```text
large datasets
distributed processing
Parquet writing
schema-based processing
streaming transformations
Silver and Gold data layers
```

## Architecture

```text
Kafka topics
    ↓
Spark Structured Streaming
    ↓
Bronze Parquet files
    ↓
Silver cleaning layer
    ↓
Gold analytics layer
```

## Read Strategy

Spark reads Kafka messages as a streaming DataFrame.

Kafka messages contain:

```text
key
value
topic
partition
offset
timestamp
```

The message value is a JSON string.

Spark will convert it into a string and store it as raw event payload in Bronze.

## Bronze Spark Schema

The Bronze Spark output will include:

```text
topic
partition
offset
kafka_timestamp
key
raw_value
ingestion_timestamp
ingestion_date
ingestion_hour
```

This keeps the raw Kafka event and technical metadata.

## Why Store Raw Value?

In Bronze, we should not over-clean the data.

The raw Kafka payload should be preserved so that later layers can reprocess it if required.

Silver will parse, clean, validate, and flatten the event payload.

## Why Parquet?

Parquet is used because it is:

```text
columnar
compressed
efficient for analytics
compatible with Spark
commonly used in lakehouse architectures
```

## Why Checkpointing?

Structured Streaming needs checkpoints to remember progress.

Without checkpointing, Spark may reprocess the same Kafka messages.

Checkpointing stores:

```text
processed offsets
streaming metadata
fault-tolerance information
```

## Why One Job for Multiple Topics?

For learning and simplicity, one Spark job can subscribe to multiple Kafka topics.

It writes all messages into a common Bronze Spark location, partitioned by topic and ingestion date.

Later, we can split jobs by domain if needed.

## Future Milestones

After this milestone:

```text
Milestone 10: Silver cleaning and validation with PySpark
Milestone 11: Gold aggregations with PySpark
Milestone 12: Load Gold outputs to PostgreSQL / dbt
```
