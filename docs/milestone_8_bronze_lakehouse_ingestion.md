# Milestone 8: Bronze Lakehouse Ingestion from Kafka

## Objective

The goal of Milestone 8 is to create a Bronze data lake ingestion layer.

So far, our Kafka consumers process events and update PostgreSQL metrics.

Now we will also store raw Kafka events in the data lake.

The new flow is:

```text
Kafka producers
        ↓
Kafka topics
        ↓
Bronze Kafka file sink consumer
        ↓
data_lake/bronze/
```

## Why We Need a Bronze Layer

PostgreSQL stores processed metrics for dashboard use.

But a real data engineering platform also stores raw event history.

The Bronze layer stores the original events as they arrived from Kafka.

This is important because raw events can be used later for:

```text
reprocessing
debugging
auditing
data quality checks
Spark transformations
Silver/Gold lakehouse layers
machine learning features
```

## What Bronze Means

Bronze means raw or near-raw data.

In our project, Bronze data means:

```text
raw Kafka event payload
Kafka topic name
Kafka partition
Kafka offset
Kafka message key
event timestamp
ingestion timestamp
```

We do not clean or transform the business data heavily in Bronze.

We simply capture it safely.

## Topics Ingested

The Bronze consumer will read from:

```text
order_events
payment_events
restaurant_events
delivery_status_events
rider_location_events
customer_app_events
```

## Folder Structure

The Bronze data will be written like this:

```text
data_lake/bronze/
├── order_events/
│   └── ingestion_date=2026-05-21/
│       └── hour=14/
│           └── events.jsonl
├── payment_events/
│   └── ingestion_date=2026-05-21/
│       └── hour=14/
│           └── events.jsonl
```

## File Format

For this milestone, we use JSON Lines format:

```text
.jsonl
```

Each line is one JSON record.

This is simple, readable, and easy to inspect.

Later, Spark can convert Bronze JSONL into Silver Parquet.

## Why Not Parquet Immediately?

Parquet is better for analytics, but JSONL is easier for raw event capture.

Bronze should preserve the incoming event as closely as possible.

Later layers can optimise it:

```text
Bronze JSONL
    ↓
Silver Parquet
    ↓
Gold aggregated tables
```

## File Created

```text
src/consumers/bronze_kafka_file_sink_consumer.py
```

## Required Python Packages

```bash
python -m pip install confluent-kafka python-dotenv
```

If using `python3`:

```bash
python3 -m pip install confluent-kafka python-dotenv
```

## Completion Criteria

Milestone 8 is complete when:

```text
Bronze consumer starts successfully
Consumer reads Kafka messages
Raw events are written to data_lake/bronze
Each topic has its own folder
Each event includes Kafka metadata
JSONL files can be inspected with head or tail
```
